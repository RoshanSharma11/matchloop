package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/RoshanSharma11/matchloop/internal/engine"
	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

var (
	numIntents    = flag.Int("intents", 10000, "number of intents to generate")
	groupSize     = flag.Int("group", 2, "group size for matching")
	maxWait       = flag.Duration("timeout", 30*time.Second, "max wait time for intents")
	eventBuffer   = flag.Int("event-buffer", 10000, "event queue buffer size")
	matchBuffer   = flag.Int("match-buffer", 1000, "match queue buffer size")
	numMarkets    = flag.Int("markets", 5, "number of different markets")
	rateLimit     = flag.Int("rate", 1000, "intents per second submission rate")
	enableMetrics = flag.Bool("metrics", true, "enable metrics collection")
)

func main() {
	flag.Parse()

	cfg := matchloop.Config{
		GroupSize:     *groupSize,
		MaxWait:       *maxWait,
		EventBuffer:   *eventBuffer,
		MatchBuffer:   *matchBuffer,
		EnableMetrics: *enableMetrics,
	}

	if err := cfg.Validate(); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}

	fmt.Println("=== Matchloop High-Performance Demo ===")
	fmt.Printf("Configuration:\n")
	fmt.Printf("  Group Size:     %d\n", cfg.GroupSize)
	fmt.Printf("  Max Wait:       %v\n", cfg.MaxWait)
	fmt.Printf("  Event Buffer:   %d\n", cfg.EventBuffer)
	fmt.Printf("  Match Buffer:   %d\n", cfg.MatchBuffer)
	fmt.Printf("  Intents:        %d\n", *numIntents)
	fmt.Printf("  Markets:        %d\n", *numMarkets)
	fmt.Printf("  Rate Limit:     %d/sec\n", *rateLimit)
	fmt.Println()

	eng := engine.New(cfg)
	eng.Start()

	// Setup graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	var (
		matchedCount   int64
		cancelledCount int64
		mu             sync.Mutex
	)

	// Start match consumer
	matchWg := sync.WaitGroup{}
	matchWg.Add(1)
	go func() {
		defer matchWg.Done()
		for match := range eng.Matches() {
			mu.Lock()
			matchedCount += int64(len(match.Intents))
			mu.Unlock()

			// Optionally log matches
			if *numIntents <= 100 {
				fmt.Printf("Match: %s (%d intents)\n", match.Key, len(match.Intents))
			}
		}
	}()

	markets := make([]string, *numMarkets)
	for i := 0; i < *numMarkets; i++ {
		markets[i] = fmt.Sprintf("MARKET-%d", i)
	}

	fmt.Println("Starting intent submission...")
	startTime := time.Now()

	// Rate limiter
	ticker := time.NewTicker(time.Second / time.Duration(*rateLimit))
	defer ticker.Stop()

	submittedCount := 0
	queueFullCount := 0
	var submissionTime time.Duration

	// Submit intents
	for i := 0; i < *numIntents; i++ {
		select {
		case <-sigCh:
			fmt.Println("\nReceived interrupt signal, shutting down...")
			submissionTime = time.Since(startTime)
			goto shutdown
		case <-ticker.C:
		}

		intent := generateIntent(i, markets)

		ticket, err := eng.Join(intent)
		if err != nil {
			if err == matchloop.ErrQueueFull {
				queueFullCount++
				i-- // retry this intent
				continue
			}
			log.Printf("Error submitting intent: %v", err)
			continue
		}

		submittedCount++

		// Randomly cancel some intents
		if rand.Float64() < 0.05 { // 5% cancellation rate
			go func(t matchloop.Ticket) {
				time.Sleep(time.Duration(rand.Intn(100)) * time.Millisecond)
				if t.Cancel() {
					mu.Lock()
					cancelledCount++
					mu.Unlock()
				}
			}(ticket)
		}

		if submittedCount%1000 == 0 {
			elapsed := time.Since(startTime)
			rate := float64(submittedCount) / elapsed.Seconds()
			fmt.Printf("Submitted: %d, Rate: %.0f/sec, Queue Full: %d\n",
				submittedCount, rate, queueFullCount)
		}
	}

	submissionTime = time.Since(startTime)
	fmt.Printf("\nSubmission complete: %d intents in %v (%.0f intents/sec)\n",
		submittedCount, submissionTime, float64(submittedCount)/submissionTime.Seconds())

	fmt.Println("\nWaiting for matches to process...")
	time.Sleep(2 * time.Second)

shutdown:
	fmt.Println("\n=== Performance Metrics ===")
	metrics := eng.GetMetrics()
	printMetrics(metrics)

	fmt.Println("\nShutting down engine...")
	shutdownCtx, shutdownCancel := context.WithTimeout(ctx, 10*time.Second)
	defer shutdownCancel()

	if err := eng.Shutdown(shutdownCtx); err != nil {
		log.Printf("Shutdown error: %v", err)
	}

	matchWg.Wait()

	fmt.Println("\n=== Final Metrics ===")
	finalMetrics := eng.GetMetrics()
	printMetrics(finalMetrics)

	fmt.Println("\n=== Summary ===")
	totalTime := time.Since(startTime)
	mu.Lock()
	matched := matchedCount
	cancelled := cancelledCount
	mu.Unlock()

	fmt.Printf("Total Runtime:        %v\n", totalTime)
	fmt.Printf("Intents Submitted:    %d\n", submittedCount)
	fmt.Printf("Intents Matched:      %d\n", matched)
	fmt.Printf("Intents Cancelled:    %d\n", cancelled)
	fmt.Printf("Matches Created:      %d\n", finalMetrics.MatchesCreated)
	fmt.Printf("Queue Full Events:    %d\n", queueFullCount)

	if finalMetrics.IntentsAdded > 0 {
		matchRate := float64(finalMetrics.IntentsMatched) / float64(finalMetrics.IntentsAdded) * 100
		fmt.Printf("Match Rate:           %.1f%%\n", matchRate)
	}

	if finalMetrics.MatchesCreated > 0 {
		avgLatency := time.Duration(finalMetrics.AvgMatchLatencyNs)
		fmt.Printf("Avg Match Latency:    %v\n", avgLatency)
	}

	throughput := float64(finalMetrics.IntentsMatched) / totalTime.Seconds()
	fmt.Printf("Match Throughput:     %.0f intents/sec\n", throughput)
}

func generateIntent(id int, markets []string) matchloop.Intent {
	market := markets[rand.Intn(len(markets))]
	intentType := matchloop.IntentBuy
	if rand.Float64() < 0.5 {
		intentType = matchloop.IntentSell
	}

	return matchloop.Intent{
		ID:        fmt.Sprintf("intent-%06d", id),
		Type:      intentType,
		Key:       market,
		Priority:  rand.Intn(10000),
		Timestamp: time.Now(),
		Metadata: map[string]interface{}{
			"quantity": rand.Intn(100) + 1,
			"price":    rand.Intn(100000) + 1000,
		},
	}
}

func printMetrics(m matchloop.MetricsSnapshot) {
	fmt.Printf("Intents Added:        %d\n", m.IntentsAdded)
	fmt.Printf("Intents Matched:      %d\n", m.IntentsMatched)
	fmt.Printf("Intents Cancelled:    %d\n", m.IntentsCancelled)
	fmt.Printf("Intents Timed Out:    %d\n", m.IntentsTimedOut)
	fmt.Printf("Matches Created:      %d\n", m.MatchesCreated)
	if m.AvgMatchLatencyNs > 0 {
		fmt.Printf("Avg Match Latency:    %v\n", time.Duration(m.AvgMatchLatencyNs))
	}
	fmt.Printf("Current Queue Depth:  %d\n", m.CurrentQueueDepth)
	fmt.Printf("Event Queue Depth:    %d\n", m.EventQueueDepth)
}
