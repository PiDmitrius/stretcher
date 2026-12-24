package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var Version = "Go"

var copyBufs = sync.Pool{New: func() any {
	b := make([]byte, 32*1024)
	return &b
}}

type IPState struct {
	queue    chan struct{}
	queued   int32
	reserved int64
	ttlast   time.Time
	next     time.Time
	cclast   float64
	ddlast   float64
	ip       string
}

var (
	ipStates     = make(map[string]*IPState)
	mapLock      = &sync.Mutex{}
	listen       string
	upstream     string
	upstreamHost string
	upstreamURL  *url.URL
	timeout      int
	upidletime   int
	upidleconns  int
	ttwindow     float64
	cctarget     float64
	concurrency  int
	maxbytes     int
	rate         int
	quant        float64
	debug        bool

	client *http.Client
)

type jsonMethod struct {
	Method string `json:"method"`
}

func main() {
	flag.StringVar(&listen, "listen", "127.0.0.1:8080", "listen address")
	flag.StringVar(&upstream, "upstream", "127.0.0.1:80", "upstream base URL (e.g. http://host:port)")
	flag.IntVar(&timeout, "timeout", 36, "upstream timeout")
	flag.IntVar(&upidletime, "upidletime", 30, "upstream idle connection timeout (0 = unlimited)")
	flag.IntVar(&upidleconns, "upidleconns", 100, "maximum idle upstream connections")
	flag.Float64Var(&ttwindow, "window", 12.0, "sliding window seconds")
	flag.Float64Var(&cctarget, "target", 4.0, "target in seconds")
	flag.IntVar(&concurrency, "concurrency", 64, "maximum concurrent requests per IP")
	flag.IntVar(&maxbytes, "maxbytes", 65536, "max body bytes")
	flag.IntVar(&rate, "rate", 0, "response bytes per second per IP (0 = unlimited)")
	flag.BoolVar(&debug, "debug", true, "enable debug logging")
	flag.Parse()

	log.SetFlags(log.Ldate | log.Ltime)
	log.Printf("Stretcher (%s)", Version)
	log.Printf("Stretching %s -> %s (timeout: %d, upidletime: %d, upidleconns: %d, window: %.0f, target: %.0f, concurrency: %d, maxbytes: %d, rate: %d, debug: %t)",
		listen, upstream, timeout, upidletime, upidleconns, ttwindow, cctarget, concurrency, maxbytes, rate, debug)

	if rate < 0 || rate > 0 && maxbytes <= 0 {
		log.Fatalf("Invalid rate %d with maxbytes %d", rate, maxbytes)
	}
	if upidletime < 0 {
		log.Fatalf("Invalid upidletime %d", upidletime)
	}
	if upidleconns <= 0 {
		log.Fatalf("Invalid upidleconns %d", upidleconns)
	}

	quant = ttwindow / cctarget

	upstream = strings.TrimPrefix(upstream, "http://")
	if i := strings.IndexByte(upstream, '/'); i >= 0 {
		upstreamHost = upstream[:i]
	} else {
		upstreamHost = upstream
		upstream = upstream + "/"
	}

	if !strings.HasPrefix(upstream, "http://") {
		upstream = "http://" + upstream
	}

	var err error
	upstreamURL, err = url.Parse(upstream)
	if err != nil {
		log.Fatalf("Failed to parse upstream URL: %v", err)
	}

	client = newClient()

	go cleanupIPStates()

	server := &http.Server{
		Addr:    listen,
		Handler: http.HandlerFunc(enqueueHandler),
	}

	log.Fatal(server.ListenAndServe())
}

func newClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DialContext: (&net.Dialer{
				Timeout: time.Duration(timeout) * time.Second,
			}).DialContext,
			DisableCompression:  true,
			MaxIdleConnsPerHost: upidleconns,
			IdleConnTimeout:     time.Duration(upidletime) * time.Second,
		},
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func cleanupIPStates() {
	window := time.Duration(ttwindow * float64(time.Second))
	ticker := time.NewTicker(window)
	defer ticker.Stop()

	for range ticker.C {
		cleanupPass(window)
	}
}

func cleanupPass(window time.Duration) {
	now := time.Now()
	mapLock.Lock()
	defer mapLock.Unlock()
	for ip, state := range ipStates {
		if atomic.LoadInt32(&state.queued) == 0 && now.Sub(state.ttlast) > window && now.Sub(state.next) > time.Second {
			delete(ipStates, ip)
		}
	}
}

func formatURI(req *http.Request, body []byte) string {
	uri := req.URL.Path
	if uri == "" {
		uri = "/"
	}
	if req.URL.RawQuery != "" {
		uri += "?" + req.URL.RawQuery
	}

	if req.Method == http.MethodPost {
		var jsonReq jsonMethod
		if err := json.Unmarshal(body, &jsonReq); err == nil && jsonReq.Method != "" {
			uri = jsonReq.Method
		} else {
			uri += " (POST)"
		}
	}

	return uri
}

func logRequestComplete(state *IPState, uri string, cc float64, statusCode int) {
	log.Printf("%s: %d (%d/%d/%d/%d): %s",
		state.ip,
		statusCode,
		atomic.LoadInt32(&state.queued),
		int(1000*state.cclast),
		int(1000*state.ddlast),
		int(1000*cc),
		uri)
}

func enqueueHandler(w http.ResponseWriter, req *http.Request) {
	switch req.Method {
	case http.MethodPost:
		req.Body = http.MaxBytesReader(w, req.Body, int64(maxbytes))
	case http.MethodGet, http.MethodOptions:
	default:
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	clientIP := getClientIP(req)
	state := getIPState(w, clientIP)
	if state == nil {
		return
	}

	defer atomic.AddInt32(&state.queued, -1)
	// The server watches for a closed connection only after the body ends, so bodies are read before queueing
	// while the waiting ones of the IP fit in maxbytes; the rest wait unread.
	var size int64
	early := false
	if req.Method == http.MethodPost {
		size = req.ContentLength
		if size < 0 {
			size = int64(maxbytes)
		}
		if size > int64(maxbytes) {
			http.Error(w, "Request Entity Too Large", http.StatusRequestEntityTooLarge)
			return
		}
		if early = atomic.AddInt64(&state.reserved, size) <= int64(maxbytes); !early {
			atomic.AddInt64(&state.reserved, -size)
		}
	}

	var body []byte
	ok := true
	if early {
		body, ok = readBody(w, req)
	}
	if ok {
		select {
		case state.queue <- struct{}{}:
		case <-req.Context().Done():
			ok = false
		}
	}
	if early {
		atomic.AddInt64(&state.reserved, -size)
	}
	if !ok {
		return
	}
	defer func() { <-state.queue }()

	if req.Method == http.MethodPost && !early {
		if body, ok = readBody(w, req); !ok {
			return
		}
	}
	handleEvent(state, w, req, body)
}

// readBody reads the POST body, answering 413 above maxbytes and 400 on a broken body, and passes it on with its length.
func readBody(w http.ResponseWriter, req *http.Request) ([]byte, bool) {
	var buf bytes.Buffer
	if req.ContentLength > 0 {
		// MinRead of spare room lets ReadFrom see EOF without growing.
		buf.Grow(int(req.ContentLength) + bytes.MinRead)
	}
	if _, err := buf.ReadFrom(req.Body); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "Request Entity Too Large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "Bad Request", http.StatusBadRequest)
		}
		return nil, false
	}
	body := buf.Bytes()
	req.Body, req.ContentLength = http.NoBody, int64(len(body))
	if len(body) > 0 {
		req.Body = io.NopCloser(bytes.NewReader(body))
	}
	return body, true
}

func getClientIP(req *http.Request) string {
	cfConnectingIP := req.Header.Get("Cf-Connecting-Ip")
	if cfConnectingIP != "" {
		return cfConnectingIP
	}

	forwarded := req.Header.Get("X-Forwarded-For")
	if forwarded != "" {
		ips := strings.Split(forwarded, ",")
		return strings.TrimSpace(ips[0])
	}

	ip, _, err := net.SplitHostPort(req.RemoteAddr)
	if err != nil {
		return req.RemoteAddr
	}
	return ip
}

func getIPState(w http.ResponseWriter, ip string) *IPState {
	mapLock.Lock()
	state := ipStates[ip]
	if state == nil {
		state = &IPState{queue: make(chan struct{}, 1), ip: ip}
		ipStates[ip] = state
	} else if atomic.LoadInt32(&state.queued) >= int32(concurrency) {
		mapLock.Unlock()
		http.Error(w, "Too Many Requests", http.StatusTooManyRequests)
		return nil
	}
	atomic.AddInt32(&state.queued, 1)
	mapLock.Unlock()
	return state
}

func handleEvent(state *IPState, w http.ResponseWriter, req *http.Request, body []byte) {
	var uri string
	if debug {
		uri = formatURI(req, body)
	}
	ttnow := time.Now()

	var ttdiff float64
	var delay float64

	if state.ttlast.IsZero() {
		ttdiff = 0
	} else {
		ttdiff = ttnow.Sub(state.ttlast).Seconds()
	}

	if ttdiff < ttwindow {
		fading := 1 - (ttdiff / ttwindow)
		state.cclast *= fading
		state.ddlast *= fading

		target := state.cclast*quant - state.cclast

		if ttdiff > target {
			delay = 0
		} else {
			delay = target - ttdiff
			if delay > ttwindow {
				delay = ttwindow
			}
		}

		delay = (state.ddlast + delay) / 2
		state.ddlast = delay
	} else {
		state.cclast = 0
		delay = 0
		state.ddlast = 0
	}

	state.ttlast = ttnow

	if delay > 0.001 {
		timer := time.NewTimer(time.Duration(delay * float64(time.Second)))

		select {
		case <-timer.C:
		case <-req.Context().Done():
			if !timer.Stop() {
				<-timer.C
			}
			if debug {
				logRequestComplete(state, uri, 0, 0)
			}
			return
		}
	}

	ttaction := time.Now()
	statusCode, paused, aborted := proxyUpstream(state, w, req)

	ttnow = time.Now()
	cc := (ttnow.Sub(ttaction) - paused).Seconds()

	ttdiff = ttnow.Sub(state.ttlast).Seconds()
	if ttdiff < ttwindow {
		fading := 1 - (ttdiff / ttwindow)
		state.cclast *= fading
		state.ddlast *= fading
	} else {
		state.cclast = 0
		state.ddlast = 0
	}

	state.cclast += cc
	state.ttlast = ttnow

	if debug {
		logRequestComplete(state, uri, cc, statusCode)
	}
	if aborted {
		panic(http.ErrAbortHandler)
	}
}

func proxyUpstream(state *IPState, w http.ResponseWriter, req *http.Request) (int, time.Duration, bool) {
	reqURL := *upstreamURL

	reqURL.Path = req.URL.Path
	reqURL.RawPath = req.URL.RawPath
	reqURL.RawQuery = req.URL.RawQuery

	ctx, cancel := context.WithCancel(req.Context())
	defer cancel()

	started := time.Now()
	var deadline *time.Timer
	if timeout > 0 {
		deadline = time.AfterFunc(time.Duration(timeout)*time.Second, cancel)
		defer deadline.Stop()
	}

	upstreamReq := (&http.Request{
		Method:        req.Method,
		URL:           &reqURL,
		Header:        req.Header,
		Body:          req.Body,
		ContentLength: req.ContentLength,
		Host:          upstreamHost,
	}).WithContext(ctx)

	resp, err := client.Do(upstreamReq)

	if err != nil {
		if req.Context().Err() != nil {
			return 0, 0, false
		}

		var statusCode int
		if netErr, ok := err.(net.Error); ctx.Err() != nil || ok && netErr.Timeout() {
			statusCode = http.StatusRequestTimeout
			http.Error(w, "Upstream Timeout", statusCode)
		} else {
			statusCode = http.StatusServiceUnavailable
			http.Error(w, "Upstream Error", statusCode)
		}
		return statusCode, 0, false
	}

	defer resp.Body.Close()

	header := w.Header()
	for k, v := range resp.Header {
		header[k] = v
	}

	w.WriteHeader(resp.StatusCode)
	rc := http.NewResponseController(w)

	if rate == 0 {
		bp := copyBufs.Get().(*[]byte)
		defer copyBufs.Put(bp)
		for first := true; ; first = false {
			n, err := resp.Body.Read(*bp)
			if n > 0 {
				if _, err := w.Write((*bp)[:n]); err != nil {
					return resp.StatusCode, 0, true
				}
			}
			if err == io.EOF {
				return resp.StatusCode, 0, false
			}
			// A full buffer bypasses the 4 KiB write buffers and leaves at most the chunk's CRLF behind;
			// flushing it costs a write, so it is flushed only after the first read, for clients that wait for the CRLF.
			if (first || n < len(*bp)) && rc.Flush() != nil || err != nil {
				return resp.StatusCode, 0, true
			}
		}
	}

	chunk := rate
	if chunk > maxbytes {
		chunk = maxbytes
	}

	left := time.Duration(timeout)*time.Second - time.Since(started)
	read := func(p []byte) (int, error) {
		start := time.Now()
		if deadline != nil {
			deadline.Reset(left)
		}
		n, err := resp.Body.Read(p)
		if deadline != nil {
			deadline.Stop()
			if left -= time.Since(start); left <= 0 || ctx.Err() != nil {
				err = context.DeadlineExceeded
			}
		}
		if err != nil {
			resp.Body.Close()
		}
		return n, err
	}

	var paused time.Duration
	write := func(b []byte) bool {
		for len(b) > 0 {
			p := b
			if len(p) > chunk {
				p = p[:chunk]
			}
			now := time.Now()
			next := state.next
			if floor := now.Add(-time.Second); next.Before(floor) {
				next = floor
			}
			next = next.Add(time.Duration(len(p)) * time.Second / time.Duration(rate))
			if wait := next.Sub(now); wait > 0 {
				timer := time.NewTimer(wait)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
				}
				paused += time.Since(now)
				if ctx.Err() != nil {
					return false
				}
			}
			state.next = next
			if _, err := w.Write(p); err != nil || rc.Flush() != nil {
				return false
			}
			b = b[len(p):]
		}
		return true
	}

	// Reading ahead up to maxbytes releases upstream before pacing when the body fits.
	size, initial := maxbytes, maxbytes
	if cl := resp.ContentLength; cl >= 0 && cl < int64(maxbytes) {
		size, initial = int(cl), int(cl)
	} else if cl < 0 && maxbytes > 4096 {
		initial = 4096
	}
	buf := make([]byte, initial)
	n := 0
	for err == nil && n < size {
		if n == len(buf) {
			grown := 2 * n
			if grown > size {
				grown = size
			}
			buf = append(buf, make([]byte, grown-n)...)
		}
		var m int
		m, err = read(buf[n:])
		n += m
	}
	if err == nil && int64(n) == resp.ContentLength {
		err = io.EOF
	}

	for err == nil || err == io.EOF {
		if !write(buf[:n]) {
			break
		}
		if err == io.EOF {
			return resp.StatusCode, paused, false
		}
		n, err = read(buf[:chunk])
	}
	return resp.StatusCode, paused, true
}
