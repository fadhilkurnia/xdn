// HTTP key-value frontend for the PostgreSQL streaming-replication reference
// service (services/postgres-cluster). Runs as the entry sidecar in each
// replica's pod, sharing the member's network namespace.
//
// The shim is deliberately DUMB: HTTP to SQL on the CO-LOCATED member
// (127.0.0.1) and nothing else. PostgreSQL never forwards writes, so a PUT
// at a hot standby fails with its read-only error, surfaced here as 409 so
// the client retries at another frontend (the same discovery a native
// client performs). Reads are served by the local member, which on a standby
// means a stale-tolerant read; a client that wants a fresh read says so with
// "X-Consistency: strong" (or ?consistency=strong) and a standby then
// answers 409 instead of a stale value.
//
//	GET  /            -> 200 once the local member is streaming (standby) or
//	                     sees all its standbys streaming (primary)
//	PUT  /kv/{key}    -> upsert on the local member (409 on a standby)
//	GET  /kv/{key}    -> read on the local member (409 on a standby if strong)
//	GET  /status      -> local replication view (pg_stat_replication,
//	                     pg_stat_wal_receiver, LSNs, sync settings)
package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	self := env("XDN_CLUSTER_SELF", "replica-?")
	port := env("XDN_CLUSTER_PEER_PORT", "5432")
	size, _ := strconv.Atoi(env("XDN_CLUSTER_SIZE", "3"))
	readyStandbys, _ := strconv.Atoi(env("XDN_PG_READY_STANDBYS", strconv.Itoa(size-1)))
	standbyReads := env("XDN_PG_STANDBY_READS", "stale") // stale | refuse
	dsn := fmt.Sprintf("postgres://%s:%s@127.0.0.1:%s/%s?sslmode=disable&connect_timeout=5",
		env("POSTGRES_USER", "xdn"), env("POSTGRES_PASSWORD", "xdnpass123"), port, env("POSTGRES_DB", "bw"))
	local, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Fatal(err)
	}
	local.SetMaxOpenConns(16)
	local.SetConnMaxIdleTime(time.Minute)

	inRecovery := func() (bool, error) {
		var r bool
		err := local.QueryRow("SELECT pg_is_in_recovery()").Scan(&r)
		return r, err
	}

	http.HandleFunc("/kv/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/kv/")
		switch r.Method {
		case http.MethodGet:
			strong := strings.EqualFold(r.Header.Get("X-Consistency"), "strong") ||
				r.URL.Query().Get("consistency") == "strong"
			if strong || standbyReads == "refuse" {
				rec, err := inRecovery()
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				if rec {
					http.Error(w, "standby: stale read refused", http.StatusConflict)
					return
				}
			}
			var v []byte
			err := local.QueryRow("SELECT v FROM kv WHERE k=$1", key).Scan(&v)
			if err == sql.ErrNoRows {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Write(v)
		case http.MethodPut, http.MethodPost:
			body, _ := io.ReadAll(r.Body)
			_, err := local.Exec(
				"INSERT INTO kv (k, v) VALUES ($1, $2) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v",
				key, body)
			if err != nil {
				// 25006 read_only_sql_transaction: this member is a standby
				if strings.Contains(err.Error(), "read-only") || strings.Contains(err.Error(), "25006") {
					http.Error(w, "standby: read-only", http.StatusConflict)
					return
				}
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			io.WriteString(w, "OK")
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	// Local replication view, for validation scripts; never consulted for routing.
	http.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		out := map[string]any{"self": self}
		rec, err := inRecovery()
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		out["in_recovery"] = rec
		out["role"] = map[bool]string{true: "standby", false: "primary"}[rec]
		if rec {
			var status, sender, slot sql.NullString
			var received, replayed sql.NullString
			var lastMsg sql.NullString
			_ = local.QueryRow(`SELECT status, sender_host, slot_name, received_lsn::text,
				last_msg_receipt_time::text FROM pg_stat_wal_receiver`).
				Scan(&status, &sender, &slot, &received, &lastMsg)
			_ = local.QueryRow("SELECT pg_last_wal_replay_lsn()::text").Scan(&replayed)
			out["receiver"] = map[string]any{"status": status.String, "sender_host": sender.String,
				"slot": slot.String, "received_lsn": received.String, "last_msg_receipt_time": lastMsg.String}
			out["replay_lsn"] = replayed.String
		} else {
			var ssn, sc, cur sql.NullString
			_ = local.QueryRow("SELECT current_setting('synchronous_standby_names')").Scan(&ssn)
			_ = local.QueryRow("SELECT current_setting('synchronous_commit')").Scan(&sc)
			_ = local.QueryRow("SELECT pg_current_wal_lsn()::text").Scan(&cur)
			out["synchronous_standby_names"] = ssn.String
			out["synchronous_commit"] = sc.String
			out["current_lsn"] = cur.String
			rows, err := local.Query(`SELECT application_name, client_addr::text, state, sync_state,
				sent_lsn::text, flush_lsn::text, replay_lsn::text,
				coalesce(extract(epoch from replay_lag) * 1000, 0) FROM pg_stat_replication`)
			standbys := []map[string]any{}
			if err == nil {
				for rows.Next() {
					var app, addr, state, sync, sent, flush, replay sql.NullString
					var lagMs float64
					if rows.Scan(&app, &addr, &state, &sync, &sent, &flush, &replay, &lagMs) == nil {
						standbys = append(standbys, map[string]any{"application_name": app.String,
							"client_addr": addr.String, "state": state.String, "sync_state": sync.String,
							"sent_lsn": sent.String, "flush_lsn": flush.String, "replay_lsn": replay.String,
							"replay_lag_ms": lagMs})
					}
				}
				rows.Close()
			}
			out["standbys"] = standbys
			rows2, err := local.Query(`SELECT slot_name, active, wal_status,
				coalesce(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0) FROM pg_replication_slots`)
			slots := []map[string]any{}
			if err == nil {
				for rows2.Next() {
					var name, walStatus sql.NullString
					var active bool
					var retained float64
					if rows2.Scan(&name, &active, &walStatus, &retained) == nil {
						slots = append(slots, map[string]any{"slot": name.String, "active": active,
							"wal_status": walStatus.String, "retained_wal_bytes": retained})
					}
				}
				rows2.Close()
			}
			out["slots"] = slots
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(out)
	})

	// Ready: a standby once its WAL receiver streams; the primary once the expected
	// number of standbys stream (so measurements never start before replication does).
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		rec, err := inRecovery()
		if err != nil {
			http.Error(w, "warming up: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		if rec {
			var status sql.NullString
			_ = local.QueryRow("SELECT status FROM pg_stat_wal_receiver").Scan(&status)
			if status.String != "streaming" {
				http.Error(w, "warming up: standby not streaming yet", http.StatusServiceUnavailable)
				return
			}
			io.WriteString(w, "ok postgres-http standby")
			return
		}
		var n int
		_ = local.QueryRow("SELECT count(*) FROM pg_stat_replication WHERE state='streaming'").Scan(&n)
		if n < readyStandbys {
			http.Error(w, fmt.Sprintf("warming up: %d of %d standbys streaming", n, readyStandbys),
				http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, "ok postgres-http primary")
	})
	log.Printf("%s: postgres-http on :8080 (member port %s, standby reads: %s)", self, port, standbyReads)
	log.Fatal(http.ListenAndServe(":8080", nil))
}
