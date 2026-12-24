// get_latency_at_rate sends HTTP requests to a URL at a target Poisson rate and
// reports latency percentiles plus success rate over a fixed duration.
// Usage (POST): go run get_latency_at_rate.go [-H "Key: Value"] [-X POST] <url> <json_payload> <duration_seconds> <target_rate>
// Usage (GET):  go run get_latency_at_rate.go [-H "Key: Value"] -X GET <url> <duration_seconds> <target_rate>
// Opt-in environment knobs (defaults unchanged when unset):
//   XDN_SEQUENTIAL=1    closed loop, one request at a time (target rate ignored)
//   XDN_NO_REDIRECT=1   do not follow redirects; 3xx responses count as success
//   XDN_PER_URL_STATS=1 also print one "per_url: path=... n=... ok=... avg_ms=...
//                       median_ms=... p90_ms=... p99_ms=... statuses=..." line
//                       per request URL path
// -urls-file entries that start with "/" are resolved against the scheme+host
// of the positional <url>. With both -urls-file and -payloads-file, request i
// uses urls[i % len(urls)] and payloads[i % len(payloads)] (lockstep).
// Examples:
//   go run eval/get_latency_at_rate.go -X GET http://localhost:8000/key 30 200
//   go run eval/get_latency_at_rate.go -X GET http://localhost:8000/key "" 30 200
//   go run eval/get_latency_at_rate.go -X POST http://localhost:8000/key '{"k":"v"}' 30 200

package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/http/cookiejar"
	neturl "net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// uniqToken, when present in a request body, is replaced by "<runTag>-<seq>"
// (runTag = this process's start time in base 36, seq = request number, "s" for
// the sanity request), so every request body is unique even across separate
// runs over the same -payloads-file (e.g. WordPress wp.uploadFile file names).
// Bodies without the token are sent unchanged.
const uniqToken = "__XDN_UNIQ__"

type result struct {
	latency    time.Duration
	success    bool
	statusCode int    // 0 means connection error
	errMsg     string // first few chars of error message (for diagnostics)
	path       string // URL path of the request (for XDN_PER_URL_STATS)
}

// noRedirect (XDN_NO_REDIRECT=1): redirects are not followed and a 3xx
// response counts as success (e.g. a successful POST /wp-login.php -> 302).
var noRedirect = os.Getenv("XDN_NO_REDIRECT") == "1"

func isSuccess(code int) bool {
	if code >= http.StatusOK && code < http.StatusMultipleChoices {
		return true
	}
	return noRedirect && code >= http.StatusMultipleChoices && code < http.StatusBadRequest
}

func urlPath(u string) string {
	if parsed, err := neturl.Parse(u); err == nil && parsed.Path != "" {
		return parsed.Path
	}
	return u
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 1 {
		return sorted[len(sorted)-1]
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

type headerList []string

func (headers *headerList) String() string {
	return strings.Join(*headers, ",")
}

func (headers *headerList) Set(value string) error {
	*headers = append(*headers, value)
	return nil
}

// hasHeader returns true if any -H arg has the given key (case-insensitive).
func hasHeader(headers []struct{ key, value string }, key string) bool {
	for _, h := range headers {
		if strings.EqualFold(h.key, key) {
			return true
		}
	}
	return false
}

func sanityCheck(client *http.Client, method string, url string, payload string, headers []struct {
	key   string
	value string
}) {
	maxRetries := 5
	for attempt := 1; attempt <= maxRetries; attempt++ {
		var body io.Reader
		if method == http.MethodPost || method == http.MethodPut {
			body = bytes.NewBufferString(payload)
		}
		req, err := http.NewRequest(method, url, body)
		if err != nil {
			fmt.Fprintf(os.Stderr, "sanity check failed to create request: %v\n", err)
			os.Exit(1)
		}
		if (method == http.MethodPost || method == http.MethodPut) && !hasHeader(headers, "Content-Type") {
			req.Header.Set("Content-Type", "application/json")
		}
		for _, header := range headers {
			req.Header.Set(header.key, header.value)
		}
		resp, err := client.Do(req)
		if err != nil {
			if attempt < maxRetries {
				fmt.Fprintf(os.Stderr, "sanity check attempt %d/%d failed: %v, retrying...\n", attempt, maxRetries, err)
				time.Sleep(2 * time.Second)
				continue
			}
			fmt.Fprintf(os.Stderr, "sanity check failed to reach endpoint: %v\n", err)
			os.Exit(1)
		}
		respBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		if readErr != nil {
			fmt.Fprintf(os.Stderr, "sanity check failed to read response: %v\n", readErr)
			os.Exit(1)
		}
		responseBody := strings.TrimSpace(string(respBytes))
		if isSuccess(resp.StatusCode) {
			fmt.Printf("example_response_status: %s\n", resp.Status)
			fmt.Printf("example_response_body: %s\n", responseBody)
			return
		}
		if attempt < maxRetries {
			fmt.Fprintf(os.Stderr, "sanity check attempt %d/%d: status %s, retrying...\n", attempt, maxRetries, resp.Status)
			time.Sleep(2 * time.Second)
			continue
		}
		fmt.Fprintf(os.Stderr, "sanity check failed with status %s\nresponse_body: %s\n", resp.Status, responseBody)
		os.Exit(1)
	}
}

func raiseFileDescriptorLimit() {
	var rlimit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rlimit); err != nil {
		fmt.Fprintf(os.Stderr, "warning: failed to get rlimit: %v\n", err)
		return
	}
	if rlimit.Cur < rlimit.Max {
		rlimit.Cur = rlimit.Max
		if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &rlimit); err != nil {
			fmt.Fprintf(os.Stderr, "warning: failed to raise fd limit to %d: %v\n", rlimit.Max, err)
		}
	}
}

func main() {
	raiseFileDescriptorLimit()

	var headerArgs headerList
	flag.Var(&headerArgs, "H", "Optional HTTP header in 'Key: Value' format (repeatable)")
	methodArg := flag.String("X", "POST", "HTTP method (POST, PUT, or GET)")
	var payloadsFile string
	flag.StringVar(&payloadsFile, "payloads-file", "",
		"File with one POST body per line; payloads cycle round-robin across requests "+
			"(the token "+uniqToken+" in a body is replaced by a per-request unique id)")
	var urlsFile string
	flag.StringVar(&urlsFile, "urls-file", "",
		"File with one URL per line; URLs cycle round-robin across requests "+
			"(a line starting with \"/\" is resolved against the scheme+host of <url>)")
	readRatio := flag.Float64("read-ratio", 0.0,
		"Fraction of requests that are GET reads (0.0=all writes, 1.0=all reads). Requires -read-url.")
	readURL := flag.String("read-url", "",
		"URL for GET (read) requests when using -read-ratio. Write URL is the positional arg.")
	enableCookies := flag.Bool("enable-cookies", false,
		"Enable cookie jar so the client sends back Set-Cookie values (e.g., XDN session timestamps).")
	perSecondOutput := flag.String("per-second-output", "",
		"Path to CSV file for per-second throughput (format: second,throughput_rps)")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "usage: %s [options] <url> <json_payload> <duration_seconds> <target_rate>\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "       %s [options] -X GET <url> <duration_seconds> <target_rate>\n", os.Args[0])
		flag.PrintDefaults()
	}
	flag.Parse()
	args := flag.Args()
	method := strings.ToUpper(strings.TrimSpace(*methodArg))
	if method != http.MethodPost && method != http.MethodGet && method != http.MethodPut {
		fmt.Fprintf(os.Stderr, "unsupported method: %s\n", method)
		os.Exit(1)
	}

	var (
		url     string
		payload string
	)
	if method == http.MethodGet {
		if len(args) != 3 && len(args) != 4 {
			flag.Usage()
			os.Exit(1)
		}
		url = args[0]
		if len(args) == 4 {
			payload = args[1]
		}
		if payload != "" {
			fmt.Fprintln(os.Stderr, "GET requests must use an empty payload")
			os.Exit(1)
		}
	} else { // POST or PUT
		if len(args) != 4 {
			flag.Usage()
			os.Exit(1)
		}
		url = args[0]
		payload = args[1]
	}

	var payloads []string
	if payloadsFile != "" {
		data, err := os.ReadFile(payloadsFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "cannot read -payloads-file: %v\n", err)
			os.Exit(1)
		}
		for _, line := range strings.Split(string(data), "\n") {
			if strings.TrimSpace(line) != "" {
				payloads = append(payloads, line)
			}
		}
		if len(payloads) == 0 {
			fmt.Fprintf(os.Stderr, "-payloads-file is empty\n")
			os.Exit(1)
		}
		payload = payloads[0] // use first entry for sanity check
	}

	var urls []string
	if urlsFile != "" {
		data, err := os.ReadFile(urlsFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "cannot read -urls-file: %v\n", err)
			os.Exit(1)
		}
		for _, line := range strings.Split(string(data), "\n") {
			if strings.TrimSpace(line) != "" {
				urls = append(urls, strings.TrimSpace(line))
			}
		}
		if len(urls) == 0 {
			fmt.Fprintf(os.Stderr, "-urls-file is empty\n")
			os.Exit(1)
		}
		base, perr := neturl.Parse(url)
		for i, u := range urls {
			if !strings.HasPrefix(u, "/") {
				continue
			}
			if perr != nil || base.Scheme == "" || base.Host == "" {
				fmt.Fprintf(os.Stderr, "cannot resolve relative -urls-file entry %q against %q\n", u, url)
				os.Exit(1)
			}
			urls[i] = base.Scheme + "://" + base.Host + u
		}
	}

	headers := make([]struct {
		key   string
		value string
	}, 0, len(headerArgs))
	for _, headerArg := range headerArgs {
		parts := strings.SplitN(headerArg, ":", 2)
		if len(parts) != 2 {
			fmt.Fprintf(os.Stderr, "invalid header: %s\n", headerArg)
			os.Exit(1)
		}
		key := strings.TrimSpace(parts[0])
		value := strings.TrimSpace(parts[1])
		if key == "" {
			fmt.Fprintf(os.Stderr, "invalid header key: %s\n", headerArg)
			os.Exit(1)
		}
		headers = append(headers, struct {
			key   string
			value string
		}{key: key, value: value})
	}

	durationIndex := 2
	if method == http.MethodGet && len(args) == 3 {
		durationIndex = 1
	}
	durationSeconds, err := strconv.ParseFloat(args[durationIndex], 64)
	if err != nil || durationSeconds <= 0 {
		fmt.Fprintln(os.Stderr, "invalid duration_seconds")
		os.Exit(1)
	}
	targetRateIndex := durationIndex + 1
	targetRate, err := strconv.ParseFloat(args[targetRateIndex], 64)
	if err != nil || targetRate <= 0 {
		fmt.Fprintln(os.Stderr, "invalid target_rate")
		os.Exit(1)
	}

	transport := &http.Transport{
		MaxIdleConns:        8192,
		MaxIdleConnsPerHost: 8192,
		MaxConnsPerHost:     8192,
	}
	// When cookies are disabled, all goroutines share a single client (no jar).
	// When cookies are enabled, each goroutine gets its own client with a
	// private cookie jar so that per-session timestamps (XDN-CC-TS-R/W) are
	// tracked independently per concurrent "session", avoiding cross-goroutine
	// timestamp leakage and cookie jar mutex contention.
	sharedClient := &http.Client{
		Transport: transport,
		Timeout:   30 * time.Second,
	}
	var checkRedirect func(*http.Request, []*http.Request) error
	if noRedirect {
		checkRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
		sharedClient.CheckRedirect = checkRedirect
	}
	newClient := func() *http.Client {
		if !*enableCookies {
			return sharedClient
		}
		j, _ := cookiejar.New(nil)
		return &http.Client{
			Transport:     transport,
			Timeout:       30 * time.Second,
			Jar:           j,
			CheckRedirect: checkRedirect,
		}
	}

	sanityURL := url
	if len(urls) > 0 {
		sanityURL = urls[0]
	}
	runTag := strconv.FormatInt(time.Now().UnixNano(), 36)
	sanityCheck(newClient(), method, sanityURL,
		strings.ReplaceAll(payload, uniqToken, runTag+"-s"), headers)

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	var payloadCounter int64
	var uniqCounter int64
	var urlCounter int64

	start := time.Now()
	end := start.Add(time.Duration(durationSeconds * float64(time.Second)))
	next := start

	// Per-second success counters for optional CSV output.
	maxSeconds := int(durationSeconds) + 60
	perSecondSuccess := make([]int64, maxSeconds)

	// XDN_SEQUENTIAL=1: closed loop with one client -- each request is sent as soon
	// as the previous response arrives (no Poisson pacing, no overlap), so latency
	// carries no queueing. The target rate is then ignored.
	sequential := os.Getenv("XDN_SEQUENTIAL") == "1"
	resultsCap := 1024
	if sequential {
		resultsCap = 1 << 20
	}
	results := make(chan result, resultsCap)
	var wg sync.WaitGroup
	totalSent := 0

	for !next.After(end) {
		now := time.Now()
		if now.Before(next) {
			time.Sleep(next.Sub(now))
		}

		// request index shared by -urls-file and -payloads-file (lockstep)
		reqIdx := int64(totalSent)
		totalSent++
		wg.Add(1)
		// Each goroutine models an independent client. With cookies enabled,
		// each gets its own cookie jar (no shared state between clients).
		// Without cookies, all goroutines share the same http.Client.
		c := newClient()
		go func() {
			defer wg.Done()

			// Decide read vs write when -read-ratio is set
			thisMethod := method
			thisURL := url
			if *readRatio > 0 && *readURL != "" && rand.Float64() < *readRatio {
				thisMethod = http.MethodGet
				thisURL = *readURL
			}

			if len(urls) > 0 {
				atomic.AddInt64(&urlCounter, 1)
				thisURL = urls[reqIdx%int64(len(urls))]
			}
			var body io.Reader
			if thisMethod == http.MethodPost || thisMethod == http.MethodPut {
				thisPayload := payload
				if len(payloads) > 0 && len(urls) > 0 {
					// lockstep: request i sends payloads[i] to urls[i]
					thisPayload = payloads[reqIdx%int64(len(payloads))]
				} else if len(payloads) > 0 {
					idx := atomic.AddInt64(&payloadCounter, 1) - 1
					thisPayload = payloads[idx%int64(len(payloads))]
				}
				if strings.Contains(thisPayload, uniqToken) {
					seq := atomic.AddInt64(&uniqCounter, 1) - 1
					thisPayload = strings.ReplaceAll(thisPayload, uniqToken,
						runTag+"-"+strconv.FormatInt(seq, 10))
				}
				body = bytes.NewBufferString(thisPayload)
			}
			thisPath := urlPath(thisURL)
			req, reqErr := http.NewRequest(thisMethod, thisURL, body)
			if reqErr != nil {
				results <- result{success: false, path: thisPath}
				return
			}
			if (thisMethod == http.MethodPost || thisMethod == http.MethodPut) && !hasHeader(headers, "Content-Type") {
				req.Header.Set("Content-Type", "application/json")
			}
			for _, header := range headers {
				req.Header.Set(header.key, header.value)
			}
			t0 := time.Now()
			resp, respErr := c.Do(req)
			latency := time.Since(t0)
			if respErr != nil {
				errStr := respErr.Error()
				if len(errStr) > 80 {
					errStr = errStr[:80]
				}
				results <- result{latency: latency, success: false, statusCode: 0, errMsg: errStr, path: thisPath}
				return
			}
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			success := isSuccess(resp.StatusCode)
			if success {
				sec := int(time.Since(start).Seconds())
				if sec >= 0 && sec < len(perSecondSuccess) {
					atomic.AddInt64(&perSecondSuccess[sec], 1)
				}
			}
			results <- result{latency: latency, success: success, statusCode: resp.StatusCode, path: thisPath}
		}()

		if sequential {
			wg.Wait()
			next = time.Now()
			continue
		}
		interval := rng.ExpFloat64() / targetRate
		if interval < 0 {
			interval = 0
		}
		next = next.Add(time.Duration(interval * float64(time.Second)))
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	latencies := make([]float64, 0, totalSent)
	successCount := 0
	statusCounts := make(map[int]int)
	errMsgCounts := make(map[string]int)
	type urlStats struct {
		n, ok     int
		latencies []float64
		statuses  map[int]int
	}
	perURLStats := os.Getenv("XDN_PER_URL_STATS") == "1"
	perURL := make(map[string]*urlStats)
	for res := range results {
		if perURLStats {
			st := perURL[res.path]
			if st == nil {
				st = &urlStats{statuses: make(map[int]int)}
				perURL[res.path] = st
			}
			st.n++
			if res.success {
				st.ok++
			}
			st.statuses[res.statusCode]++
			if res.latency > 0 {
				st.latencies = append(st.latencies, float64(res.latency)/float64(time.Millisecond))
			}
		}
		if res.success {
			successCount++
		}
		statusCounts[res.statusCode]++
		if res.errMsg != "" {
			errMsgCounts[res.errMsg]++
		}
		// Include all requests with a measured latency (success or error response)
		// so that survivorship bias does not hide queueing effects.
		if res.latency > 0 {
			latencies = append(latencies, float64(res.latency)/float64(time.Millisecond))
		}
	}

	elapsed := time.Since(start).Seconds()
	if elapsed <= 0 {
		elapsed = durationSeconds
	}
	// actualRate measures the send rate during the active send window,
	// not including the tail drain time for in-flight responses.
	actualRate := float64(totalSent) / durationSeconds
	throughput := float64(successCount) / elapsed

	minLatency := 0.0
	maxLatency := 0.0
	avgLatency := 0.0
	medianLatency := 0.0
	p90Latency := 0.0
	p95Latency := 0.0
	p99Latency := 0.0
	if len(latencies) > 0 {
		sort.Float64s(latencies)
		minLatency = latencies[0]
		maxLatency = latencies[len(latencies)-1]
		sum := 0.0
		for _, value := range latencies {
			sum += value
		}
		avgLatency = sum / float64(len(latencies))
		medianLatency = percentile(latencies, 0.5)
		p90Latency = percentile(latencies, 0.9)
		p95Latency = percentile(latencies, 0.95)
		p99Latency = percentile(latencies, 0.99)
	}

	fmt.Printf("total_requests_sent: %d\n", totalSent)
	fmt.Printf("total_successful_responses: %d\n", successCount)
	fmt.Printf("actual_achieved_rate_rps: %.2f\n", actualRate)
	fmt.Printf("actual_throughput_rps: %.2f\n", throughput)
	fmt.Printf("min_latency_ms: %.2f\n", minLatency)
	fmt.Printf("max_latency_ms: %.2f\n", maxLatency)
	fmt.Printf("average_latency_ms: %.2f\n", avgLatency)
	fmt.Printf("median_latency_ms: %.2f\n", medianLatency)
	fmt.Printf("p90_latency_ms: %.2f\n", p90Latency)
	fmt.Printf("p95_latency_ms: %.2f\n", p95Latency)
	fmt.Printf("p99_latency_ms: %.2f\n", p99Latency)

	// Print status code distribution
	fmt.Println("--- status_code_distribution ---")
	for code, count := range statusCounts {
		if code == 0 {
			fmt.Printf("  connection_error: %d\n", count)
		} else {
			fmt.Printf("  status_%d: %d\n", code, count)
		}
	}

	// Print error message distribution (top errors)
	if len(errMsgCounts) > 0 {
		fmt.Println("--- error_messages ---")
		for msg, count := range errMsgCounts {
			fmt.Printf("  [%d] %s\n", count, msg)
		}
	}

	// XDN_PER_URL_STATS=1: the same latency stats per request URL path
	// (statuses: code:count, 0 = connection error).
	if perURLStats {
		paths := make([]string, 0, len(perURL))
		for p := range perURL {
			paths = append(paths, p)
		}
		sort.Strings(paths)
		for _, p := range paths {
			st := perURL[p]
			sort.Float64s(st.latencies)
			avg := 0.0
			for _, v := range st.latencies {
				avg += v
			}
			if len(st.latencies) > 0 {
				avg /= float64(len(st.latencies))
			}
			codes := make([]int, 0, len(st.statuses))
			for c := range st.statuses {
				codes = append(codes, c)
			}
			sort.Ints(codes)
			parts := make([]string, 0, len(codes))
			for _, c := range codes {
				parts = append(parts, fmt.Sprintf("%d:%d", c, st.statuses[c]))
			}
			fmt.Printf("per_url: path=%s n=%d ok=%d avg_ms=%.2f median_ms=%.2f p90_ms=%.2f p99_ms=%.2f statuses=%s\n",
				p, st.n, st.ok, avg, percentile(st.latencies, 0.5),
				percentile(st.latencies, 0.9), percentile(st.latencies, 0.99),
				strings.Join(parts, ","))
		}
	}

	// Write per-second throughput CSV if requested.
	if *perSecondOutput != "" {
		f, ferr := os.Create(*perSecondOutput)
		if ferr != nil {
			fmt.Fprintf(os.Stderr, "failed to create per-second output file: %v\n", ferr)
		} else {
			fmt.Fprintln(f, "second,throughput_rps")
			limit := int(durationSeconds) + 10
			if limit > len(perSecondSuccess) {
				limit = len(perSecondSuccess)
			}
			for sec := 0; sec < limit; sec++ {
				fmt.Fprintf(f, "%d,%.1f\n", sec, float64(perSecondSuccess[sec]))
			}
			f.Close()
			fmt.Fprintf(os.Stderr, "per-second throughput written to %s\n", *perSecondOutput)
		}
	}
}
