package main

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"strings"
	"time"
)

// Proxy relays one upstream event stream to connected clients.
type Proxy struct {
	Upstream string
	Client   *http.Client
	Recorder *Recorder
	MaxLine  int
}

// NewProxy builds a Proxy for the given upstream base URL.
func NewProxy(upstream string, rec *Recorder) *Proxy {
	return &Proxy{
		Upstream: strings.TrimRight(upstream, "/"),
		Client:   &http.Client{Transport: http.DefaultTransport},
		Recorder: rec,
		MaxLine:  1 << 20,
	}
}

// ServeHTTP opens the upstream stream and copies event lines to the client.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.Upstream+r.URL.Path, nil)
	if err != nil {
		http.Error(w, "bad upstream", http.StatusBadGateway)
		return
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")

	start := time.Now()
	resp, err := p.Client.Do(req)
	if err != nil {
		http.Error(w, "upstream unreachable", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		http.Error(w, "upstream status "+resp.Status, http.StatusBadGateway)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	events, bytes, status := p.copy(ctx, w, flusher, resp.Body)
	p.Recorder.Observe(StreamStats{
		Path:       r.URL.Path,
		Events:     events,
		Bytes:      bytes,
		DurationMS: time.Since(start).Milliseconds(),
		Status:     status,
	})
}

// copy streams frame lines downstream and reports what it observed.
func (p *Proxy) copy(ctx context.Context, w io.Writer, flusher http.Flusher, body io.Reader) (int, int64, string) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), p.MaxLine)

	var events int
	var bytes int64
	for scanner.Scan() {
		if ctx.Err() != nil {
			return events, bytes, "canceled"
		}
		line := scanner.Text()
		if _, err := io.WriteString(w, line+"\n"); err != nil {
			return events, bytes, "client_gone"
		}
		bytes += int64(len(line)) + 1
		if line == "" {
			events++
		}
		flusher.Flush()
	}
	if err := scanner.Err(); err != nil {
		return events, bytes, "upstream_error"
	}
	return events, bytes, "complete"
}
