package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const KiB = 1024

var payload = func() []byte {
	b := make([]byte, 1024*KiB)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return b
}()

func serveN(w http.ResponseWriter, r *http.Request) {
	n, _ := strconv.Atoi(r.URL.Query().Get("n"))
	w.Header().Set("Content-Length", strconv.Itoa(n))
	w.Write(payload[:n])
}

// A test that configures more than once does it in subtests: closing the proxy in cleanup
// waits for its handlers before the next configure rewrites the globals they read.
func configure(t *testing.T, h http.HandlerFunc, r, mb, to int) string {
	t.Helper()
	up := httptest.NewServer(h)
	t.Cleanup(up.Close)

	upstreamURL, _ = url.Parse(up.URL + "/")
	upstreamHost = upstreamURL.Host
	rate = r
	maxbytes = mb
	timeout = to
	upidletime = 30
	upidleconns = 100
	ttwindow = 12
	cctarget = 4
	quant = ttwindow / cctarget
	concurrency = 64
	client = newClient()
	debug = false
	ipStates = make(map[string]*IPState)

	px := httptest.NewServer(http.HandlerFunc(enqueueHandler))
	t.Cleanup(px.Close)
	return px.URL
}

func fetch(ctx context.Context, url, ip string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Cf-Connecting-Ip", ip)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return b, resp.StatusCode, err
}

func fetchN(t *testing.T, px, ip string, n int) time.Duration {
	t.Helper()
	start := time.Now()
	b, code, err := fetch(context.Background(), fmt.Sprintf("%s/?n=%d", px, n), ip)
	if err != nil || code != http.StatusOK || !bytes.Equal(b, payload[:n]) {
		t.Errorf("n=%d: code %d, %d bytes, err %v", n, code, len(b), err)
	}
	return time.Since(start)
}

func within(t *testing.T, name string, d, lo, hi time.Duration) {
	t.Helper()
	if d < lo || d > hi {
		t.Errorf("%s: %v not in [%v, %v]", name, d, lo, hi)
	}
}

func waitIP(t *testing.T, ip string, queued int32, reserved int64) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(time.Millisecond) {
		mapLock.Lock()
		state := ipStates[ip]
		mapLock.Unlock()
		if state != nil && atomic.LoadInt32(&state.queued) == queued && atomic.LoadInt64(&state.reserved) == reserved {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: queued not %d or reserved not %d", ip, queued, reserved)
		}
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

type closeBody struct {
	io.ReadCloser
	once sync.Once
	at   chan time.Time
}

func (b *closeBody) Close() error {
	b.once.Do(func() { b.at <- time.Now() })
	return b.ReadCloser.Close()
}

// recordCloses reports when stretcher closes upstream response bodies.
func recordCloses() chan time.Time {
	at := make(chan time.Time, 16)
	base := client.Transport
	client.Transport = roundTrip(func(req *http.Request) (*http.Response, error) {
		resp, err := base.RoundTrip(req)
		if err == nil {
			resp.Body = &closeBody{ReadCloser: resp.Body, at: at}
		}
		return resp, err
	})
	return at
}

func TestUnlimited(t *testing.T) {
	px := configure(t, serveN, 0, 64*KiB, 0)
	within(t, "1 MiB", fetchN(t, px, "10.0.0.1", 1024*KiB), 0, time.Second)
}

func TestPaced(t *testing.T) {
	px := configure(t, serveN, 256*KiB, 64*KiB, 0)
	start := time.Now()
	within(t, "512 KiB at 256 KiB/s, 1 s of it ahead", fetchN(t, px, "10.0.1.1", 512*KiB), 900*time.Millisecond, 1500*time.Millisecond)
	fetchN(t, px, "10.0.1.1", 256*KiB)
	within(t, "next request without a new second ahead", time.Since(start), 1900*time.Millisecond, 2600*time.Millisecond)
	within(t, "empty body", fetchN(t, px, "10.0.1.2", 0), 0, 100*time.Millisecond)
}

func TestNoBurst(t *testing.T) {
	t.Run("short bodies", func(t *testing.T) {
		px := configure(t, serveN, 8*KiB, 64*KiB, 36)
		within(t, "8 KiB at 8 KiB/s at once", fetchN(t, px, "10.0.9.1", 8*KiB), 0, 100*time.Millisecond)
		start := time.Now()
		for i := 0; i < 16; i++ {
			fetchN(t, px, "10.0.9.4", KiB)
		}
		within(t, "16 KiB in 1 KiB responses to one IP at 8 KiB/s", time.Since(start), 900*time.Millisecond, 1500*time.Millisecond)
	})

	t.Run("first portion", func(t *testing.T) {
		px := configure(t, serveN, 64*KiB, 64*KiB, 36)
		req, _ := http.NewRequest(http.MethodGet, px+"/?n=131072", nil)
		req.Header.Set("Cf-Connecting-Ip", "10.0.9.2")
		start := time.Now()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if _, err := resp.Body.Read(make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		within(t, "first byte at once", time.Since(start), 0, 100*time.Millisecond)
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			t.Fatal(err)
		}
		within(t, "128 KiB at 64 KiB/s", time.Since(start), 900*time.Millisecond, 1500*time.Millisecond)
	})

	t.Run("after upstream pause", func(t *testing.T) {
		pause := func(w http.ResponseWriter, r *http.Request) {
			w.Write(payload[:64*KiB])
			w.(http.Flusher).Flush()
			time.Sleep(2 * time.Second)
			w.Write(payload[64*KiB : 192*KiB])
		}
		px := configure(t, pause, 64*KiB, 64*KiB, 36)
		start := time.Now()
		b, _, err := fetch(context.Background(), px, "10.0.9.3")
		if err != nil || !bytes.Equal(b, payload[:192*KiB]) {
			t.Fatalf("%d bytes, err %v", len(b), err)
		}
		within(t, "2 s pause + 128 KiB at 64 KiB/s", time.Since(start), 2900*time.Millisecond, 3600*time.Millisecond)
	})
}

type slowFlush struct {
	*httptest.ResponseRecorder
	flushes   int
	writes    []time.Time
	unblocked time.Time
}

func (f *slowFlush) Write(b []byte) (int, error) {
	f.writes = append(f.writes, time.Now())
	return f.ResponseRecorder.Write(b)
}

func (f *slowFlush) Flush() {
	if f.flushes++; f.flushes == 1 {
		time.Sleep(2 * time.Second)
		f.unblocked = time.Now()
	}
}

func TestNoBurstAfterClientBlock(t *testing.T) {
	configure(t, serveN, KiB, 64*KiB, 36)
	w := &slowFlush{ResponseRecorder: httptest.NewRecorder()}
	req := httptest.NewRequest(http.MethodGet, "/?n=4096", nil)
	req.Header.Set("Cf-Connecting-Ip", "10.0.11.1")
	enqueueHandler(w, req)
	if w.flushes == 0 || !bytes.Equal(w.Body.Bytes(), payload[:4*KiB]) || len(w.writes) != 4 {
		t.Fatalf("%d bytes in %d writes", w.Body.Len(), len(w.writes))
	}
	within(t, "portion after a blocked flush at once", w.writes[1].Sub(w.unblocked), 0, 100*time.Millisecond)
	within(t, "2 KiB after a blocked flush", w.writes[3].Sub(w.writes[1]), 1900*time.Millisecond, 2500*time.Millisecond)
}

func TestPacedShortReads(t *testing.T) {
	configure(t, serveN, 16*KiB, 12*KiB, 0)
	client.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
		var parts []io.Reader
		for i := 0; i < 28*KiB; i += KiB {
			parts = append(parts, bytes.NewReader(payload[i:i+KiB]))
		}
		return &http.Response{StatusCode: http.StatusOK, ContentLength: 28 * KiB, Body: io.NopCloser(io.MultiReader(parts...))}, nil
	})
	w := httptest.NewRecorder()
	start := time.Now()
	_, _, aborted := proxyUpstream(&IPState{}, w, httptest.NewRequest(http.MethodGet, "/", nil))
	if aborted || !bytes.Equal(w.Body.Bytes(), payload[:28*KiB]) {
		t.Fatalf("aborted %v, %d bytes", aborted, w.Body.Len())
	}
	within(t, "28 KiB at 16 KiB/s in 1 KiB reads", time.Since(start), 650*time.Millisecond, 1200*time.Millisecond)
}

func TestUpstreamReleasedBeforePacingEnds(t *testing.T) {
	px := configure(t, serveN, 32*KiB, 64*KiB, 36)
	closes := recordCloses()
	start := time.Now()
	within(t, "64 KiB at 32 KiB/s", fetchN(t, px, "10.0.2.1", 64*KiB), 900*time.Millisecond, 1500*time.Millisecond)
	within(t, "upstream closed", (<-closes).Sub(start), 0, 500*time.Millisecond)
}

func TestClientDisconnect(t *testing.T) {
	px := configure(t, serveN, 32*KiB, 64*KiB, 36)
	closes := recordCloses()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, _, err := fetch(ctx, px+"/?n=1048576", "10.0.3.1"); err == nil {
		t.Fatal("expected cancelled request")
	}
	select {
	case at := <-closes:
		within(t, "upstream closed", at.Sub(start), 0, time.Second)
	case <-time.After(2 * time.Second):
		t.Fatal("upstream body not closed")
	}
	fetchN(t, px, "10.0.3.1", 32*KiB)
	within(t, "next request after the sent portion", time.Since(start), 900*time.Millisecond, 1500*time.Millisecond)
}

func TestPerIP(t *testing.T) {
	px := configure(t, serveN, 128*KiB, 64*KiB, 36)
	parallel := func(ips ...string) time.Duration {
		start := time.Now()
		var wg sync.WaitGroup
		for _, ip := range ips {
			wg.Add(1)
			go func(ip string) {
				defer wg.Done()
				fetchN(t, px, ip, 192*KiB)
			}(ip)
		}
		wg.Wait()
		return time.Since(start)
	}
	within(t, "two IPs", parallel("10.0.4.1", "10.0.4.2"), 400*time.Millisecond, 1000*time.Millisecond)
	within(t, "one IP twice", parallel("10.0.4.3", "10.0.4.3"), 1900*time.Millisecond, 2500*time.Millisecond)
}

func TestConcurrency(t *testing.T) {
	hold := make(chan struct{})
	px := configure(t, func(w http.ResponseWriter, r *http.Request) {
		<-hold
		serveN(w, r)
	}, 0, 64*KiB, 36)
	concurrency = 2
	var wg sync.WaitGroup
	defer wg.Wait()
	defer close(hold)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fetchN(t, px, "10.0.12.1", KiB)
		}()
	}
	waitIP(t, "10.0.12.1", 2, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, code, _ := fetch(ctx, px+"/?n=1", "10.0.12.1"); code != http.StatusTooManyRequests {
		t.Errorf("request over concurrency: %d, want 429", code)
	}
}

func TestQueuedCancel(t *testing.T) {
	for _, post := range []bool{false, true} {
		t.Run(fmt.Sprintf("post %v", post), func(t *testing.T) {
			hold := make(chan struct{})
			entered := make(chan struct{}, 2)
			px := configure(t, func(w http.ResponseWriter, r *http.Request) {
				entered <- struct{}{}
				<-hold
				serveN(w, r)
			}, 0, 64*KiB, 36)
			var wg sync.WaitGroup
			defer wg.Wait()
			defer close(hold)
			wg.Add(1)
			go func() {
				defer wg.Done()
				fetchN(t, px, "10.0.13.1", KiB)
			}()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("first request not at upstream")
			}
			ctx, cancel := context.WithCancel(context.Background())
			wg.Add(1)
			go func() {
				defer wg.Done()
				req, _ := http.NewRequestWithContext(ctx, http.MethodGet, px, nil)
				if post {
					req, _ = http.NewRequestWithContext(ctx, http.MethodPost, px, bytes.NewReader(payload[:KiB]))
				}
				req.Header.Set("Cf-Connecting-Ip", "10.0.13.1")
				if resp, err := http.DefaultClient.Do(req); err == nil {
					resp.Body.Close()
				}
			}()
			var reserved int64
			if post {
				reserved = KiB
			}
			waitIP(t, "10.0.13.1", 2, reserved)
			cancel()
			waitIP(t, "10.0.13.1", 1, 0)
		})
	}
}

// postBody sends body from ip, with Content-Length or chunked.
func postBody(t *testing.T, px, ip string, body []byte, chunked bool) int {
	t.Helper()
	var r io.Reader = bytes.NewReader(body)
	if chunked {
		r = struct{ io.Reader }{r}
	}
	req, _ := http.NewRequest(http.MethodPost, px, r)
	req.Header.Set("Cf-Connecting-Ip", ip)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Error(err)
		return 0
	}
	resp.Body.Close()
	return resp.StatusCode
}

func TestPostOverMaxbytes(t *testing.T) {
	for _, down := range []bool{false, true} {
		for _, chunked := range []bool{false, true} {
			for _, d := range []bool{false, true} {
				t.Run(fmt.Sprintf("down %v chunked %v debug %v", down, chunked, d), func(t *testing.T) {
					var hits atomic.Int32
					px := configure(t, func(w http.ResponseWriter, r *http.Request) {
						hits.Add(1)
					}, 0, KiB, 36)
					debug = d
					if down {
						l, err := net.Listen("tcp", "127.0.0.1:0")
						if err != nil {
							t.Fatal(err)
						}
						upstreamURL.Host = l.Addr().String()
						upstreamHost = upstreamURL.Host
						l.Close()
					}
					if code := postBody(t, px, "10.0.14.1", payload[:KiB+1], chunked); code != http.StatusRequestEntityTooLarge {
						t.Errorf("code %d, want 413", code)
					}
					if n := hits.Load(); n != 0 {
						t.Errorf("upstream got %d requests", n)
					}
					waitIP(t, "10.0.14.1", 0, 0)
				})
			}
		}
	}
}

func TestPostBody(t *testing.T) {
	for _, n := range []int{0, 200, KiB} {
		for _, chunked := range []bool{false, true} {
			for _, d := range []bool{false, true} {
				t.Run(fmt.Sprintf("n %d chunked %v debug %v", n, chunked, d), func(t *testing.T) {
					px := configure(t, func(w http.ResponseWriter, r *http.Request) {
						b, err := io.ReadAll(r.Body)
						if err != nil || !bytes.Equal(b, payload[:n]) || r.ContentLength != int64(n) || r.TransferEncoding != nil {
							t.Errorf("upstream got %d bytes, Content-Length %d, %v, err %v", len(b), r.ContentLength, r.TransferEncoding, err)
						}
					}, 0, KiB, 36)
					debug = d
					if code := postBody(t, px, "10.0.20.1", payload[:n], chunked); code != http.StatusOK {
						t.Errorf("code %d", code)
					}
				})
			}
		}
	}
}

// hold starts a GET from ip that the upstream keeps until release; the test waits for it in cleanup.
func hold(t *testing.T, px, ip string, entered <-chan struct{}) {
	t.Helper()
	done := make(chan struct{})
	t.Cleanup(func() { <-done })
	go func() {
		defer close(done)
		fetchN(t, px, ip, KiB)
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first request not at upstream")
	}
}

// holding serves GET after release, signalling entered, and passes POST to post.
func holding(entered chan<- struct{}, release <-chan struct{}, post http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			post(w, r)
			return
		}
		entered <- struct{}{}
		<-release
		serveN(w, r)
	}
}

func TestPostEarlyRead(t *testing.T) {
	release := make(chan struct{})
	var wg sync.WaitGroup
	defer wg.Wait()
	defer close(release)
	entered := make(chan struct{}, 1)
	px := configure(t, holding(entered, release, func(w http.ResponseWriter, r *http.Request) {
		t.Error("POST at upstream")
	}), 0, 64*KiB, 36)
	hold(t, px, "10.0.22.1", entered)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, px, bytes.NewReader(payload[:200]))
			req.Header.Set("Cf-Connecting-Ip", "10.0.22.1")
			if resp, err := http.DefaultClient.Do(req); err == nil {
				resp.Body.Close()
			}
		}()
	}
	waitIP(t, "10.0.22.1", 21, 20*200)
	cancel()
	wg.Wait()
	waitIP(t, "10.0.22.1", 1, 0)
}

func TestPostLateRead(t *testing.T) {
	release := make(chan struct{})
	var wg sync.WaitGroup
	defer wg.Wait()
	var once sync.Once
	free := func() { once.Do(func() { close(release) }) }
	defer free()
	entered := make(chan struct{}, 1)
	px := configure(t, holding(entered, release, func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if n, _ := strconv.Atoi(r.URL.Query().Get("len")); err != nil || len(b) != n || !bytes.Equal(b, payload[:n]) || r.ContentLength != int64(n) {
			t.Errorf("upstream got %d bytes, Content-Length %d, err %v, want %d", len(b), r.ContentLength, err, n)
		}
	}), 0, 4*KiB, 36)
	hold(t, px, "10.0.23.1", entered)
	for i, c := range []struct {
		n       int
		chunked bool
	}{{3 * KiB, false}, {3 * KiB, false}, {2 * KiB, true}} {
		c := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			if code := postBody(t, fmt.Sprintf("%s/?len=%d", px, c.n), "10.0.23.1", payload[:c.n], c.chunked); code != http.StatusOK {
				t.Errorf("code %d", code)
			}
		}()
		waitIP(t, "10.0.23.1", int32(i+2), 3*KiB)
	}
	free()
	wg.Wait()
	waitIP(t, "10.0.23.1", 0, 0)
}

func TestPostReadError(t *testing.T) {
	px := configure(t, serveN, 0, 64*KiB, 36)
	conn, err := net.Dial("tcp", strings.TrimPrefix(px, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fmt.Fprintf(conn, "POST / HTTP/1.1\r\nHost: px\r\nCf-Connecting-Ip: 10.0.24.1\r\nContent-Length: 200\r\n\r\n%s", payload[:100])
	waitIP(t, "10.0.24.1", 1, 200)
	conn.Close()
	waitIP(t, "10.0.24.1", 0, 0)
}

func TestPostBrokenBody(t *testing.T) {
	for _, late := range []bool{false, true} {
		for _, chunked := range []bool{false, true} {
			t.Run(fmt.Sprintf("late %v chunked %v", late, chunked), func(t *testing.T) {
				release := make(chan struct{})
				var wg sync.WaitGroup
				defer wg.Wait()
				var once sync.Once
				free := func() { once.Do(func() { close(release) }) }
				defer free()
				entered := make(chan struct{}, 1)
				px := configure(t, holding(entered, release, func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Query().Has("broken") {
						t.Error("broken POST at upstream")
					}
					io.Copy(io.Discard, r.Body)
				}), 0, 4*KiB, 36)
				queued := int32(1)
				if late {
					hold(t, px, "10.0.25.1", entered)
					wg.Add(1)
					go func() {
						defer wg.Done()
						if code := postBody(t, px, "10.0.25.1", payload[:3*KiB], false); code != http.StatusOK {
							t.Errorf("code %d", code)
						}
					}()
					waitIP(t, "10.0.25.1", 2, 3*KiB)
					queued = 3
				}

				conn, err := net.Dial("tcp", strings.TrimPrefix(px, "http://"))
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(5 * time.Second))
				fmt.Fprint(conn, "POST /?broken HTTP/1.1\r\nHost: px\r\nCf-Connecting-Ip: 10.0.25.1\r\n")
				if chunked {
					fmt.Fprint(conn, "Transfer-Encoding: chunked\r\n\r\nzz\r\n")
				} else {
					fmt.Fprintf(conn, "Content-Length: 2048\r\n\r\n%s", payload[:100])
					conn.(*net.TCPConn).CloseWrite()
				}
				if late {
					waitIP(t, "10.0.25.1", queued, 3*KiB)
					free()
				}
				resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
				if err != nil {
					t.Fatal(err)
				}
				resp.Body.Close()
				if resp.StatusCode != http.StatusBadRequest {
					t.Errorf("code %d, want 400", resp.StatusCode)
				}
				free()
				wg.Wait()
				waitIP(t, "10.0.25.1", 0, 0)
			})
		}
	}
}

func TestEscapedPath(t *testing.T) {
	const path = "/a%2Fb?c=d"
	px := configure(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, r.RequestURI) }, 0, KiB, 36)
	if uri, code, err := fetch(context.Background(), px+path, "10.0.15.1"); err != nil || code != http.StatusOK || string(uri) != path {
		t.Errorf("code %d, err %v, upstream got %q", code, err, uri)
	}
}

func TestUpstreamBrokenBody(t *testing.T) {
	for _, cl := range []bool{false, true} {
		broken := func(w http.ResponseWriter, r *http.Request) {
			if cl {
				w.Header().Set("Content-Length", strconv.Itoa(2*KiB))
			}
			w.Write(payload[:KiB])
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}
		for _, r := range []int{0, KiB} {
			t.Run(fmt.Sprintf("cl %v rate %d", cl, r), func(t *testing.T) {
				px := configure(t, broken, r, 64*KiB, 36)
				start := time.Now()
				b, _, err := fetch(context.Background(), px, "10.0.6.1")
				if err == nil {
					t.Errorf("truncated body of %d bytes delivered as complete", len(b))
				}
				want := KiB
				if r > 0 {
					want = 0
				}
				if len(b) != want {
					t.Errorf("%d bytes of a broken body delivered, want %d", len(b), want)
				}
				within(t, "broken body not paced out", time.Since(start), 0, 500*time.Millisecond)
			})
		}
	}
}

func TestUnlimitedUpstreamPause(t *testing.T) {
	for _, c := range []struct {
		cl   bool
		head int
	}{{false, KiB}, {true, KiB}, {false, 32 * KiB}, {true, 32 * KiB}} {
		cl, head := c.cl, c.head
		t.Run(fmt.Sprintf("cl %v head %d", cl, head), func(t *testing.T) {
			release := make(chan struct{})
			px := configure(t, func(w http.ResponseWriter, r *http.Request) {
				if cl {
					w.Header().Set("Content-Length", strconv.Itoa(2*head))
				}
				w.Write(payload[:head])
				w.(http.Flusher).Flush()
				<-release
				w.Write(payload[head : 2*head])
			}, 0, 64*KiB, 36)
			got := make(chan error, 1)
			conn, err := net.Dial("tcp", strings.TrimPrefix(px, "http://"))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			// Raw reads: the first chunk counts only with its CRLF, which some clients wait for.
			want := head
			if !cl {
				want += len(fmt.Sprintf("%x\r\n\r\n", head))
			}
			go func() {
				fmt.Fprint(conn, "GET / HTTP/1.1\r\nHost: px\r\nCf-Connecting-Ip: 10.0.18.1\r\n\r\n")
				br := bufio.NewReader(conn)
				_, err := http.ReadResponse(br, nil)
				if err == nil {
					_, err = io.ReadFull(br, make([]byte, want))
				}
				got <- err
			}()
			select {
			case err := <-got:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(2 * time.Second):
				t.Error("data before the upstream pause not delivered")
			}
			close(release)
		})
	}
}

func TestTimeout(t *testing.T) {
	t.Run("stalled upstream", func(t *testing.T) {
		px := configure(t, func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }, 0, 64*KiB, 1)
		start := time.Now()
		_, code, err := fetch(context.Background(), px, "10.0.7.1")
		if err != nil || code != http.StatusRequestTimeout {
			t.Errorf("code %d, err %v", code, err)
		}
		within(t, "408", time.Since(start), 900*time.Millisecond, 1500*time.Millisecond)
	})

	trickle := func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i < 50; i++ {
			w.Write(payload[:KiB])
			w.(http.Flusher).Flush()
			select {
			case <-time.After(100 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
		}
	}
	for _, r := range []int{0, 64 * KiB} {
		t.Run(fmt.Sprintf("upstream slower than rate %d", r), func(t *testing.T) {
			px := configure(t, trickle, r, 64*KiB, 1)
			start := time.Now()
			if _, _, err := fetch(context.Background(), px, "10.0.7.2"); err == nil {
				t.Error("not cut")
			}
			within(t, "cut", time.Since(start), 900*time.Millisecond, 1800*time.Millisecond)
		})
	}

	t.Run("fast upstream with small portions", func(t *testing.T) {
		big := func(w http.ResponseWriter, r *http.Request) {
			if r.URL.RawQuery != "" {
				serveN(w, r)
				return
			}
			w.Write(payload[:384*KiB])
		}
		px := configure(t, big, 128*KiB, KiB, 1)
		start := time.Now()
		b, _, err := fetch(context.Background(), px, "10.0.7.4")
		if err != nil || len(b) != 384*KiB {
			t.Fatalf("%d bytes, err %v", len(b), err)
		}
		within(t, "384 KiB at 128 KiB/s in 1 KiB portions", time.Since(start), 1900*time.Millisecond, 2600*time.Millisecond)
		within(t, "next request", fetchN(t, px, "10.0.7.4", KiB), 0, 300*time.Millisecond)
	})

	t.Run("upstream waits add up across pacing", func(t *testing.T) {
		staged := func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(600 * time.Millisecond)
			w.Write(payload[:64*KiB])
			w.(http.Flusher).Flush()
			time.Sleep(1600 * time.Millisecond)
			w.Write(payload[64*KiB : 128*KiB])
		}
		px := configure(t, staged, 32*KiB, 64*KiB, 1)
		start := time.Now()
		if _, _, err := fetch(context.Background(), px, "10.0.7.5"); err == nil {
			t.Error("not cut")
		}
		within(t, "0.6 s + 0.4 s of upstream waits around 1 s of pacing", time.Since(start), 1900*time.Millisecond, 2500*time.Millisecond)
	})

	t.Run("paced response longer than timeout", func(t *testing.T) {
		px := configure(t, serveN, 64*KiB, 64*KiB, 1)
		within(t, "192 KiB at 64 KiB/s", fetchN(t, px, "10.0.7.3", 192*KiB), 1900*time.Millisecond, 2600*time.Millisecond)
	})

	t.Run("body read past the budget", func(t *testing.T) {
		px := configure(t, serveN, 64*KiB, 64*KiB, 1)
		client.Transport = roundTrip(func(*http.Request) (*http.Response, error) {
			body := lateReader{bytes.NewReader(payload[:KiB]), 1200 * time.Millisecond}
			return &http.Response{StatusCode: http.StatusOK, ContentLength: KiB, Body: io.NopCloser(body)}, nil
		})
		if b, _, err := fetch(context.Background(), px, "10.0.7.6"); err == nil {
			t.Errorf("%d bytes delivered after the budget", len(b))
		}
	})
}

// lateReader returns data after delay regardless of the request context.
type lateReader struct {
	io.Reader
	delay time.Duration
}

func (r lateReader) Read(p []byte) (int, error) {
	time.Sleep(r.delay)
	return r.Reader.Read(p)
}

func TestUpstreamIdle(t *testing.T) {
	for _, c := range []struct {
		idle  int
		dials int32
	}{{8, 8}, {4, 12}} {
		t.Run(fmt.Sprintf("upidleconns %d", c.idle), func(t *testing.T) {
			// Upstream holds each round until all its requests arrive, so they need separate connections.
			var mu sync.Mutex
			cond := sync.NewCond(&mu)
			arrived, want := 0, 0
			px := configure(t, func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				arrived++
				cond.Broadcast()
				for arrived < want {
					cond.Wait()
				}
				mu.Unlock()
				serveN(w, r)
			}, 0, 64*KiB, 36)
			upidletime = 1
			upidleconns = c.idle
			client = newClient()
			tr := client.Transport.(*http.Transport)
			var dials int32
			dial := tr.DialContext
			tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				atomic.AddInt32(&dials, 1)
				return dial(ctx, network, addr)
			}
			round := func() int32 {
				mu.Lock()
				want += 8
				mu.Unlock()
				release := time.AfterFunc(5*time.Second, func() {
					mu.Lock()
					want = arrived
					cond.Broadcast()
					mu.Unlock()
				})
				defer release.Stop()
				var wg sync.WaitGroup
				for i := 0; i < 8; i++ {
					wg.Add(1)
					go func(i int) {
						defer wg.Done()
						fetchN(t, px, fmt.Sprintf("10.0.10.%d", i), KiB)
					}(i)
				}
				wg.Wait()
				return atomic.LoadInt32(&dials)
			}

			if d := round(); d != 8 {
				t.Errorf("first round: %d dials, want 8", d)
			}
			if d := round(); d != c.dials {
				t.Errorf("second round: %d dials, want %d", d, c.dials)
			}
			time.Sleep(1500 * time.Millisecond)
			fetchN(t, px, "10.0.10.0", KiB)
			if d := atomic.LoadInt32(&dials); d != c.dials+1 {
				t.Errorf("idle connection outlived upidletime: %d dials, want %d", d, c.dials+1)
			}
		})
	}
}

func TestCleanupKeepsDebt(t *testing.T) {
	now := time.Now()
	ipStates = map[string]*IPState{
		"debt": {ttlast: now.Add(-time.Hour), next: now.Add(-time.Second / 2)},
		"idle": {ttlast: now.Add(-time.Hour), next: now.Add(-2 * time.Second)},
	}
	cleanupPass(time.Minute)
	if _, ok := ipStates["debt"]; !ok {
		t.Error("state with less than a second of credit removed")
	}
	if _, ok := ipStates["idle"]; ok {
		t.Error("idle state kept")
	}
}

func TestFastRate(t *testing.T) {
	big := func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i < 6; i++ {
			w.Write(payload)
		}
	}
	px := configure(t, big, 2*1024*KiB, KiB, 36)
	start := time.Now()
	b, _, err := fetch(context.Background(), px, "10.0.17.1")
	if err != nil || len(b) != 6*len(payload) {
		t.Fatalf("%d bytes, err %v", len(b), err)
	}
	within(t, "6 MiB at 2 MiB/s in 1 KiB portions", time.Since(start), 1900*time.Millisecond, 2800*time.Millisecond)
}

func TestCleanupRace(t *testing.T) {
	px := configure(t, serveN, 0, 64*KiB, 36)
	window := 50 * time.Millisecond

	stop := make(chan struct{})
	cleaned := make(chan struct{})
	go func() {
		defer close(cleaned)
		for {
			select {
			case <-stop:
				return
			default:
				cleanupPass(window)
				time.Sleep(time.Millisecond)
			}
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				fetchN(t, px, fmt.Sprintf("10.0.8.%d", i%4), KiB)
				time.Sleep(time.Duration(j%3) * 30 * time.Millisecond)
			}
		}(i)
	}
	wg.Wait()
	close(stop)
	<-cleaned

	time.Sleep(window)
	cleanupPass(window)
	mapLock.Lock()
	left := len(ipStates)
	mapLock.Unlock()
	if left != 0 {
		t.Errorf("%d idle IP states left", left)
	}
}
