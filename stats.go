package main

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// StreamStats captures the outcome of a single proxied stream.
type StreamStats struct {
	Path       string `json:"path"`
	Events     int    `json:"events"`
	Bytes      int64  `json:"bytes"`
	DurationMS int64  `json:"duration_ms"`
	Status     string `json:"status"`
}

// Snapshot is the JSON document served from the stats endpoint.
type Snapshot struct {
	Streams  int           `json:"streams"`
	Events   int           `json:"events"`
	Bytes    int64         `json:"bytes"`
	UptimeMS int64         `json:"uptime_ms"`
	Recent   []StreamStats `json:"recent"`
}

// Recorder keeps counters for finished streams and is safe for concurrent use.
type Recorder struct {
	mu      sync.Mutex
	started time.Time
	streams int
	events  int
	bytes   int64
	recent  []StreamStats
	limit   int
}

// NewRecorder returns a Recorder that retains the most recent limit streams.
func NewRecorder(limit int) *Recorder {
	if limit <= 0 {
		limit = 20
	}
	return &Recorder{started: time.Now(), limit: limit, recent: make([]StreamStats, 0, limit)}
}

// Observe folds one finished stream into the running totals.
func (r *Recorder) Observe(s StreamStats) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.streams++
	r.events += s.Events
	r.bytes += s.Bytes
	r.recent = append(r.recent, s)
	if len(r.recent) > r.limit {
		r.recent = r.recent[len(r.recent)-r.limit:]
	}
}

// Snapshot returns a consistent copy of the current counters.
func (r *Recorder) Snapshot() Snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	recent := make([]StreamStats, len(r.recent))
	copy(recent, r.recent)
	return Snapshot{
		Streams:  r.streams,
		Events:   r.events,
		Bytes:    r.bytes,
		UptimeMS: time.Since(r.started).Milliseconds(),
		Recent:   recent,
	}
}

// Handler serves the counters as indented JSON.
func (r *Recorder) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(r.Snapshot())
	})
}
