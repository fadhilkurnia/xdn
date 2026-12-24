// HTTP key-value frontend for the Riak KV reference service
// (services/riak-cluster). Runs as the entry sidecar in each replica's pod.
//
// The shim is deliberately DUMB: it rewrites the uniform KV surface onto
// Riak's own HTTP API on the CO-LOCATED member (127.0.0.1:8098) and nothing
// else — no topology awareness, no routing.
//
//	GET  /            -> 200 once the local node answers /ping
//	PUT  /kv/{key}    -> PUT /buckets/bw/keys/{key}?w=1&dw=0
//	GET  /kv/{key}    -> GET /buckets/bw/keys/{key}?r=1
//
// w=1&dw=0 is passed per request as well as being set in the bucket props by
// the member entrypoint: the bucket-props call can lose a race with the
// first writes, and Riak's DEFAULT (w=quorum, dw=quorum) would silently
// make this a quorum shape rather than the asynchronous one being measured.
//
// Every frontend accepts writes. Note that Riak picks the coordinating vnode
// from the key's position on the ring, so even at w=1 a write may be
// coordinated by a REMOTE node — one extra hop that belongs to Riak's design,
// not to this shim.
package main

import (
	"bytes"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"
)

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func main() {
	port := envOr("XDN_RIAK_HTTP_PORT", "8098")
	bucket := envOr("XDN_RIAK_BUCKET", "bw")
	w := envOr("XDN_RIAK_W", "1")
	dw := envOr("XDN_RIAK_DW", "0")
	r1 := envOr("XDN_RIAK_R", "1")

	base := "http://127.0.0.1:" + port
	keys := base + "/buckets/" + bucket + "/keys/"
	client := &http.Client{Timeout: 10 * time.Second}

	http.HandleFunc("/kv/", func(w2 http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/kv/")
		switch r.Method {
		case http.MethodPut, http.MethodPost:
			body, _ := io.ReadAll(r.Body)
			req, _ := http.NewRequest("PUT", keys+key+"?w="+w+"&dw="+dw+"&returnbody=false",
				bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/octet-stream")
			resp, err := client.Do(req)
			if err != nil {
				http.Error(w2, err.Error(), http.StatusInternalServerError)
				return
			}
			defer resp.Body.Close()
			b, _ := io.ReadAll(resp.Body)
			if resp.StatusCode >= 300 {
				http.Error(w2, string(b), resp.StatusCode)
				return
			}
			io.WriteString(w2, "OK")
		case http.MethodGet:
			resp, err := client.Get(keys + key + "?r=" + r1)
			if err != nil {
				http.Error(w2, err.Error(), http.StatusInternalServerError)
				return
			}
			defer resp.Body.Close()
			b, _ := io.ReadAll(resp.Body)
			if resp.StatusCode == http.StatusNotFound {
				http.Error(w2, "not found", http.StatusNotFound)
				return
			}
			if resp.StatusCode >= 300 {
				http.Error(w2, string(b), resp.StatusCode)
				return
			}
			w2.Write(b)
		default:
			http.Error(w2, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	http.HandleFunc("/", func(w2 http.ResponseWriter, r *http.Request) {
		resp, err := client.Get(base + "/ping")
		if err != nil || resp.StatusCode != 200 {
			http.Error(w2, "warming up", http.StatusServiceUnavailable)
			return
		}
		resp.Body.Close()
		io.WriteString(w2, "ok riak-http")
	})
	log.Fatal(http.ListenAndServe(":8080", nil))
}
