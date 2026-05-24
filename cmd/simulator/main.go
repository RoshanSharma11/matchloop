package main

import (
	"embed"
	"io/fs"
	"log"
	"net/http"
)

//go:embed static
var staticFiles embed.FS

func main() {
	mux := http.NewServeMux()

	// REST API
	mux.HandleFunc("/api/sim/start", handleStart)
	mux.HandleFunc("/api/sim/stop", handleStop)
	mux.HandleFunc("/api/sim/reset", handleReset)
	mux.HandleFunc("/api/sim/status", handleStatus)

	// SSE streams
	mux.HandleFunc("/api/sim/metrics/stream", handleMetricsStream)
	mux.HandleFunc("/api/sim/matches/stream", handleMatchesStream)

	// Serve embedded static files
	sub, err := fs.Sub(staticFiles, "static")
	if err != nil {
		log.Fatalf("failed to sub static FS: %v", err)
	}
	mux.Handle("/", http.FileServer(http.FS(sub)))

	addr := ":8080"
	log.Printf("Matchloop Simulator running at http://localhost%s", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatalf("server error: %v", err)
	}
}
