package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// sseWrite sends a single SSE event to the client.
func sseWrite(w http.ResponseWriter, eventType string, data any) error {
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", eventType, payload)
	return err
}

// handleMetricsStream pushes a MetricsPayload every 200ms via SSE.
func handleMetricsStream(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			snapshot := globalSim.Snapshot()
			if err := sseWrite(w, "metrics", snapshot); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

// handleMatchesStream pushes new MatchEvents as they arrive via SSE.
func handleMatchesStream(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	// Start from the current tail so the client only sees new events
	var lastSeen int64
	globalSim.mu.Lock()
	lastSeen = globalSim.matchRing.total
	globalSim.mu.Unlock()

	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			events, newTotal := globalSim.matchRing.Since(lastSeen)
			if len(events) == 0 {
				continue
			}
			lastSeen = newTotal
			if err := sseWrite(w, "matches", events); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}
