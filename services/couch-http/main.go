// HTTP key-value frontend for the CouchDB async-replication reference
// service (services/couch-cluster). Runs as the entry sidecar in each
// replica's pod.
//
// The shim is deliberately DUMB: it talks to the CO-LOCATED CouchDB on
// 127.0.0.1:5984 and nothing else — no topology awareness, no routing.
// CouchDB commits the write locally and the continuous pull replications
// carry it to the peers afterwards, so every frontend accepts writes and
// none of them waits for a peer.
//
// Document-per-write with a unique id is what keeps this honest: updating
// one shared doc id would make concurrent writers at different frontends
// collide on _rev (409), and the retry traffic, not the replication, would
// dominate the measurement. The id carries this replica's ordinal, so no
// two frontends can ever generate the same id under uniform (spread) load.
//
//	GET  /            -> 200 once the local CouchDB answers /_up
//	PUT  /kv/{key}    -> create doc "{key}:{ordinal}:{counter}" locally
//	GET  /kv/{key}    -> newest local doc for {key}
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const port = "5984"

var (
	base    = "http://127.0.0.1:" + port
	db      = envOr("XDN_COUCH_DB", "bw")
	user    = envOr("COUCHDB_USER", "admin")
	pass    = envOr("COUCHDB_PASSWORD", "xdnpass123")
	ordinal = envOr("XDN_CLUSTER_ORDINAL", "0")

	counter int64
	mu      sync.RWMutex
	lastID  = map[string]string{} // key -> most recent doc id written here

	client = &http.Client{Timeout: 10 * time.Second}
)

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func do(method, path string, body []byte) (int, []byte, error) {
	req, err := http.NewRequest(method, base+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.SetBasicAuth(user, pass)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b, nil
}

// newest local doc for key, via the _all_docs range [key: , key:￰]
func lookup(key string) (string, bool) {
	mu.RLock()
	id, ok := lastID[key]
	mu.RUnlock()
	if ok {
		return id, true
	}
	q := url.Values{}
	q.Set("descending", "true")
	q.Set("limit", "1")
	// descending scans high -> low, so start at the upper bound
	q.Set("start_key", fmt.Sprintf("%q", key+":￿"))
	q.Set("end_key", fmt.Sprintf("%q", key+":"))
	code, b, err := do("GET", "/"+db+"/_all_docs?"+q.Encode(), nil)
	if err != nil || code != 200 {
		return "", false
	}
	var r struct {
		Rows []struct{ ID string } `json:"rows"`
	}
	if json.Unmarshal(b, &r) != nil || len(r.Rows) == 0 {
		return "", false
	}
	return r.Rows[0].ID, true
}

func main() {
	http.HandleFunc("/kv/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/kv/")
		switch r.Method {
		case http.MethodPut, http.MethodPost:
			body, _ := io.ReadAll(r.Body)
			id := fmt.Sprintf("%s:%s:%d", key, ordinal, atomic.AddInt64(&counter, 1))
			doc, _ := json.Marshal(map[string]string{"k": key, "v": string(body)})
			code, b, err := do("PUT", "/"+db+"/"+url.PathEscape(id), doc)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			if code != 201 && code != 202 {
				http.Error(w, string(b), code)
				return
			}
			mu.Lock()
			lastID[key] = id
			mu.Unlock()
			io.WriteString(w, "OK")
		case http.MethodGet:
			id, ok := lookup(key)
			if !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			code, b, err := do("GET", "/"+db+"/"+url.PathEscape(id), nil)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			if code != 200 {
				http.Error(w, string(b), code)
				return
			}
			var doc struct{ V string }
			if json.Unmarshal(b, &doc) == nil {
				io.WriteString(w, doc.V)
				return
			}
			w.Write(b)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if code, _, err := do("GET", "/_up", nil); err != nil || code != 200 {
			http.Error(w, "warming up", http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, "ok couch-http")
	})
	log.Fatal(http.ListenAndServe(":8080", nil))
}
