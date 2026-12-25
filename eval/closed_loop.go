package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strconv"
	"sync"
	"time"
)

func main() {
	url := os.Args[1]
	n, _ := strconv.Atoi(os.Args[2])
	d, _ := strconv.Atoi(os.Args[3])
	svc := ""
	if len(os.Args) > 4 {
		svc = os.Args[4]
	}
	tr := &http.Transport{MaxIdleConnsPerHost: n + 1}
	c := &http.Client{Transport: tr, Timeout: 20 * time.Second}
	var mu sync.Mutex
	var all []float64
	bad := 0
	run := func(d time.Duration, rec bool) {
		end := time.Now().Add(d)
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var l []float64
				b := 0
				for time.Now().Before(end) {
					t := time.Now()
					q, _ := http.NewRequest("POST", url, bytes.NewReader([]byte(`{"author": "abc", "title": "xyz"}`)))
					q.Header.Set("Content-Type", "application/json")
					if svc != "" {
						q.Header.Set("XDN", svc)
					}
					r, e := c.Do(q)
					if e != nil {
						b++
						continue
					}
					io.Copy(io.Discard, r.Body)
					r.Body.Close()
					if r.StatusCode != 200 {
						b++
						continue
					}
					l = append(l, float64(time.Since(t).Microseconds())/1000)
				}
				if rec {
					mu.Lock()
					all = append(all, l...)
					bad += b
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
	}
	run(2*time.Second, false)
	run(time.Duration(d)*time.Second, true)
	sort.Float64s(all)
	k := len(all)
	if k == 0 {
		fmt.Println("none", bad)
		return
	}
	fmt.Printf("c=%-3d rps=%-7.0f p50=%.2f p99=%.2f bad=%d\n", n, float64(k)/float64(d), all[k/2], all[k*99/100], bad)
}
