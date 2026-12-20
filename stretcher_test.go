package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync"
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

// serveN writes the first ?n= bytes of payload.
func serveN(w http.ResponseWriter, r *http.Request) {
	n, _ := strconv.Atoi(r.URL.Query().Get("n"))
	w.Header().Set("Content-Length", strconv.Itoa(n))
	w.Write(payload[:n])
}

func configure(t *testing.T, h http.HandlerFunc, r, mb, to int) string {
	t.Helper()
	up := httptest.NewServer(h)
	t.Cleanup(up.Close)

	upstreamURL, _ = url.Parse(up.URL + "/")
	upstreamHost = upstreamURL.Host
	client = &http.Client{Transport: &http.Transport{}}
	rate = r
	maxbytes = mb
	timeout = to
	ttwindow = 12
	cctarget = 4
	quant = ttwindow / cctarget
	concurrency = 64
	debug = false
	// Runs after px.Close, which waits for the handlers.
	t.Cleanup(func() {
		mapLock.Lock()
		for _, state := range ipStates {
			close(state.queue)
		}
		ipStates = make(map[string]*IPState)
		mapLock.Unlock()
	})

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

// bodyCloses reports when stretcher closes upstream response bodies
// and splits their reads into at most maxRead bytes.
type bodyCloses struct {
	http.RoundTripper
	at      chan time.Time
	maxRead int
}

type closeBody struct {
	io.ReadCloser
	once    sync.Once
	at      chan time.Time
	maxRead int
}

func (b *closeBody) Read(p []byte) (int, error) {
	if len(p) > b.maxRead {
		p = p[:b.maxRead]
	}
	return b.ReadCloser.Read(p)
}

func (b *closeBody) Close() error {
	b.once.Do(func() { b.at <- time.Now() })
	return b.ReadCloser.Close()
}

func (c *bodyCloses) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := c.RoundTripper.RoundTrip(req)
	if err == nil {
		resp.Body = &closeBody{ReadCloser: resp.Body, at: c.at, maxRead: c.maxRead}
	}
	return resp, err
}

func recordCloses(maxRead int) chan time.Time {
	at := make(chan time.Time, 16)
	client.Transport = &bodyCloses{RoundTripper: client.Transport, at: at, maxRead: maxRead}
	return at
}

func TestUnlimited(t *testing.T) {
	px := configure(t, serveN, 0, 64*KiB, 36)
	within(t, "1 MiB", fetchN(t, px, "10.0.0.1", 1024*KiB), 0, time.Second)
}

func TestPaced(t *testing.T) {
	px := configure(t, serveN, 256*KiB, 64*KiB, 36)
	within(t, "512 KiB at 256 KiB/s", fetchN(t, px, "10.0.1.1", 512*KiB), 1900*time.Millisecond, 2600*time.Millisecond)
	within(t, "64 KiB at 256 KiB/s", fetchN(t, px, "10.0.1.2", 64*KiB), 200*time.Millisecond, 600*time.Millisecond)
}

func TestNoBurst(t *testing.T) {
	t.Run("short body", func(t *testing.T) {
		px := configure(t, serveN, 8*KiB, 64*KiB, 36)
		within(t, "1 KiB at 8 KiB/s", fetchN(t, px, "10.0.9.1", KiB), 120*time.Millisecond, 400*time.Millisecond)
	})

	t.Run("first portion", func(t *testing.T) {
		px := configure(t, serveN, 64*KiB, 64*KiB, 36)
		req, _ := http.NewRequest(http.MethodGet, px+"/?n=65536", nil)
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
		within(t, "first byte at 8 KiB portions of 64 KiB/s", time.Since(start), 120*time.Millisecond, 400*time.Millisecond)
	})

	t.Run("after upstream pause", func(t *testing.T) {
		pause := func(w http.ResponseWriter, r *http.Request) {
			w.Write(payload[:64*KiB])
			w.(http.Flusher).Flush()
			time.Sleep(2 * time.Second)
			w.Write(payload[64*KiB : 128*KiB])
		}
		px := configure(t, pause, 64*KiB, 64*KiB, 36)
		start := time.Now()
		b, _, err := fetch(context.Background(), px, "10.0.9.3")
		if err != nil || !bytes.Equal(b, payload[:128*KiB]) {
			t.Fatalf("%d bytes, err %v", len(b), err)
		}
		within(t, "2 s pause + 64 KiB at 64 KiB/s", time.Since(start), 2900*time.Millisecond, 3600*time.Millisecond)
	})
}

// slowFlush blocks the first flush to the client.
type slowFlush struct {
	*httptest.ResponseRecorder
	flushes int
	writes  []time.Time
}

func (f *slowFlush) Write(b []byte) (int, error) {
	f.writes = append(f.writes, time.Now())
	return f.ResponseRecorder.Write(b)
}

func (f *slowFlush) Flush() {
	if f.flushes++; f.flushes == 1 {
		time.Sleep(time.Second)
	}
}

func TestNoBurstAfterClientBlock(t *testing.T) {
	configure(t, serveN, 8*KiB, 64*KiB, 36)
	w := &slowFlush{ResponseRecorder: httptest.NewRecorder()}
	req := httptest.NewRequest(http.MethodGet, "/?n=16384", nil)
	req.Header.Set("Cf-Connecting-Ip", "10.0.11.1")
	enqueueHandler(w, req)
	if !bytes.Equal(w.Body.Bytes(), payload[:16*KiB]) || len(w.writes) != 16 {
		t.Fatalf("%d bytes in %d writes", w.Body.Len(), len(w.writes))
	}
	within(t, "8 KiB after a blocked flush", w.writes[9].Sub(w.writes[1]), 900*time.Millisecond, 1500*time.Millisecond)
}

func TestZeroTimeout(t *testing.T) {
	for _, r := range []int{0, 256 * KiB} {
		t.Run(fmt.Sprintf("rate %d", r), func(t *testing.T) {
			px := configure(t, serveN, r, 64*KiB, 0)
			fetchN(t, px, "10.0.10.1", 128*KiB)
		})
	}
}

func TestUpstreamReleasedBeforePacingEnds(t *testing.T) {
	px := configure(t, serveN, 32*KiB, 64*KiB, 36)
	closes := recordCloses(100)
	start := time.Now()
	within(t, "64 KiB at 32 KiB/s", fetchN(t, px, "10.0.2.1", 64*KiB), 1900*time.Millisecond, 2600*time.Millisecond)
	within(t, "upstream closed", (<-closes).Sub(start), 0, 500*time.Millisecond)
}

func TestClientDisconnect(t *testing.T) {
	px := configure(t, serveN, 64*KiB, 64*KiB, 36)
	closes := recordCloses(32 * KiB)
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
	within(t, "next request", fetchN(t, px, "10.0.3.1", KiB), 0, 500*time.Millisecond)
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
				fetchN(t, px, ip, 128*KiB)
			}(ip)
		}
		wg.Wait()
		return time.Since(start)
	}
	within(t, "two IPs", parallel("10.0.4.1", "10.0.4.2"), 900*time.Millisecond, 1500*time.Millisecond)
	within(t, "one IP twice", parallel("10.0.4.3", "10.0.4.3"), 1900*time.Millisecond, 2600*time.Millisecond)
}

func TestConsumptionExcludesPacing(t *testing.T) {
	px := configure(t, serveN, 128*KiB, 64*KiB, 36)
	fetchN(t, px, "10.0.5.1", 256*KiB)
	within(t, "next request", fetchN(t, px, "10.0.5.1", KiB), 0, 300*time.Millisecond)
}

func TestUpstreamBrokenBody(t *testing.T) {
	broken := func(w http.ResponseWriter, r *http.Request) {
		w.Write(payload[:10*KiB])
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}
	for _, r := range []int{0, KiB} {
		t.Run(fmt.Sprintf("rate %d", r), func(t *testing.T) {
			px := configure(t, broken, r, 64*KiB, 36)
			start := time.Now()
			b, _, err := fetch(context.Background(), px, "10.0.6.1")
			if err == nil {
				t.Errorf("truncated body of %d bytes delivered as complete", len(b))
			}
			if r > 0 && len(b) > 0 {
				t.Errorf("%d bytes of a broken body delivered", len(b))
			}
			within(t, "broken body not paced out", time.Since(start), 0, 500*time.Millisecond)
		})
	}
}

// Each configure runs in its own subtest: closing the proxy in cleanup waits for
// its handlers before the next configure rewrites the globals they read.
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
			for i := 0; i < 4; i++ {
				w.Write(payload)
			}
		}
		px := configure(t, big, 4096*KiB, KiB, 1)
		start := time.Now()
		b, _, err := fetch(context.Background(), px, "10.0.7.4")
		if err != nil || len(b) != 4*len(payload) {
			t.Fatalf("%d bytes, err %v", len(b), err)
		}
		within(t, "4 MiB at 4 MiB/s in 1 KiB portions", time.Since(start), 900*time.Millisecond, 2500*time.Millisecond)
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
		px := configure(t, staged, 64*KiB, 64*KiB, 1)
		start := time.Now()
		if _, _, err := fetch(context.Background(), px, "10.0.7.5"); err == nil {
			t.Error("not cut")
		}
		within(t, "0.6 s + 0.4 s of upstream waits around 1 s of pacing", time.Since(start), 1900*time.Millisecond, 2500*time.Millisecond)
	})

	t.Run("paced response longer than timeout", func(t *testing.T) {
		px := configure(t, serveN, 64*KiB, 64*KiB, 1)
		within(t, "192 KiB at 64 KiB/s", fetchN(t, px, "10.0.7.3", 192*KiB), 2900*time.Millisecond, 3600*time.Millisecond)
	})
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
	mapLock.RLock()
	left := len(ipStates)
	mapLock.RUnlock()
	if left != 0 {
		t.Errorf("%d idle IP states left", left)
	}
}
