// HTTP key-value frontend for the go-craq CRAQ chain reference service
// (services/craq-cluster). Runs as the entry sidecar in each replica's pod.
//
// CRAQ splits the two operations by design, and the shim mirrors that
// exactly — it adds no routing of its own:
//
//	PUT  /kv/{key} -> Write on the CHAIN'S COORDINATOR (replica-0:1234).
//	                  CRAQ has a single write entry point; a node cannot
//	                  accept a client write directly, so every frontend
//	                  forwards there and every frontend accepts writes.
//	GET  /kv/{key} -> Read on the CO-LOCATED node (127.0.0.1). CRAQ's whole
//	                  point: any node serves reads. A clean version answers
//	                  locally; a dirty one makes the node ask the TAIL for
//	                  the latest committed version.
//	GET  /         -> 200 once the local node answers Ping.
//
// Transport is go-craq's own net/rpc client (transport/netrpc), so the wire
// protocol is the project's, not something re-implemented here.
package main

import (
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/despreston/go-craq/transport"
	"github.com/despreston/go-craq/transport/netrpc"
)

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

// net/rpc clients are not safe for concurrent Call on a broken connection,
// and the measurement driver is concurrent, so each client is mutex-guarded
// and reconnected lazily after a failure.
type conn struct {
	mu   sync.Mutex
	addr string
	cdr  transport.CoordinatorClient
	node transport.NodeClient
}

func (c *conn) coordinator() (transport.CoordinatorClient, error) {
	if c.cdr != nil {
		return c.cdr, nil
	}
	cl := netrpc.NewCoordinatorClient()
	if err := cl.Connect(c.addr); err != nil {
		return nil, err
	}
	c.cdr = cl
	return cl, nil
}

func (c *conn) local() (transport.NodeClient, error) {
	if c.node != nil {
		return c.node, nil
	}
	cl := netrpc.NewNodeClient()
	if err := cl.Connect(localNode); err != nil {
		return nil, err
	}
	c.node = cl
	return cl, nil
}

var (
	localNode string
	c         *conn
)

func main() {
	peerPort := envOr("XDN_CLUSTER_PEER_PORT", "1235")
	cdrPort := envOr("CRAQ_COORDINATOR_PORT", "1234")
	head := strings.Split(envOr("XDN_CLUSTER_PEERS", "replica-0"), ",")[0]

	localNode = "127.0.0.1:" + peerPort
	c = &conn{addr: head + ":" + cdrPort}

	http.HandleFunc("/kv/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/kv/")
		c.mu.Lock()
		defer c.mu.Unlock()
		switch r.Method {
		case http.MethodPut, http.MethodPost:
			body, _ := io.ReadAll(r.Body)
			cl, err := c.coordinator()
			if err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			if err := cl.Write(key, body); err != nil {
				c.cdr = nil // force a reconnect on the next request
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			io.WriteString(w, "OK")
		case http.MethodGet:
			cl, err := c.local()
			if err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			_, v, err := cl.Read(key)
			if err != nil {
				// A key the chain has never committed reads as an error;
				// that is a 404, not a node failure.
				if strings.Contains(strings.ToLower(err.Error()), "not found") {
					http.Error(w, "not found", http.StatusNotFound)
					return
				}
				c.node = nil
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Write(v)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		cl, err := c.local()
		if err != nil {
			http.Error(w, "warming up", http.StatusServiceUnavailable)
			return
		}
		if err := cl.Ping(); err != nil {
			c.node = nil
			http.Error(w, "warming up", http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, "ok craq-http")
	})

	srv := &http.Server{Addr: ":8080", ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second}
	log.Fatal(srv.ListenAndServe())
}
