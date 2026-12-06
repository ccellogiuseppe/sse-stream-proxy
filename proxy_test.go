package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met before deadline")
}

func TestProxyForwardsFrames(t *testing.T) {
	const body = "data: one\n\ndata: two\n\n"
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, body)
	}))
	defer up.Close()

	rec := NewRecorder(5)
	srv := httptest.NewServer(NewProxy(up.URL, rec))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/events")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()

	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(got) != body {
		t.Fatalf("body = %q, want %q", got, body)
	}

	waitFor(t, func() bool { return rec.Snapshot().Streams == 1 })
	if n := rec.Snapshot().Events; n != 2 {
		t.Fatalf("events = %d, want 2", n)
	}
}

func TestProxyReportsUpstreamFailure(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "upstream down", http.StatusInternalServerError)
	}))
	defer up.Close()

	srv := httptest.NewServer(NewProxy(up.URL, NewRecorder(3)))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/events")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", resp.StatusCode)
	}
}

func TestRecorderRetainsRecentStreams(t *testing.T) {
	rec := NewRecorder(2)
	rec.Observe(StreamStats{Path: "/events", Events: 3, Bytes: 30})
	rec.Observe(StreamStats{Path: "/events", Events: 1, Bytes: 10})
	rec.Observe(StreamStats{Path: "/events", Events: 2, Bytes: 20})

	snap := rec.Snapshot()
	if snap.Streams != 3 || snap.Events != 6 || snap.Bytes != 60 {
		t.Fatalf("totals = %+v", snap)
	}
	if len(snap.Recent) != 2 {
		t.Fatalf("recent = %d, want 2", len(snap.Recent))
	}
}

func TestStatsHandlerServesJSON(t *testing.T) {
	rec := NewRecorder(4)
	rec.Observe(StreamStats{Path: "/events", Events: 2, Status: "complete"})

	w := httptest.NewRecorder()
	rec.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/_stats", nil))

	if ct := w.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content type = %q", ct)
	}
	var snap Snapshot
	if err := json.Unmarshal(w.Body.Bytes(), &snap); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if snap.Events != 2 {
		t.Fatalf("events = %d, want 2", snap.Events)
	}
}
