package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/RoshanSharma11/matchloop/internal/engine"
	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

func main() {
	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       5 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   100,
		EnableMetrics: true,
	}

	eng := engine.New(cfg)
	eng.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := eng.Shutdown(ctx); err != nil {
			log.Printf("Shutdown error: %v", err)
		}
	}()

	go func() {
		for match := range eng.Matches() {
			fmt.Printf("✓ Match found for %s with %d intents\n", match.Key, len(match.Intents))
			for _, intent := range match.Intents {
				fmt.Printf("  - Intent %s (type: %d, priority: %d)\n",
					intent.ID, intent.Type, intent.Priority)
			}
			fmt.Println()
		}
	}()

	// Example 1: Simple buy/sell matching
	fmt.Println("=== Example 1: Simple Buy/Sell ===")

	buyIntent := matchloop.Intent{
		ID:        "buy-001",
		Type:      matchloop.IntentBuy,
		Key:       "BTC-USD",
		Priority:  50000,
		Timestamp: time.Now(),
	}

	sellIntent := matchloop.Intent{
		ID:        "sell-001",
		Type:      matchloop.IntentSell,
		Key:       "BTC-USD",
		Priority:  49000,
		Timestamp: time.Now(),
	}

	buyTicket, err := eng.Join(buyIntent)
	if err != nil {
		log.Fatalf("Failed to join buy intent: %v", err)
	}
	fmt.Printf("Submitted buy intent: %s\n", buyTicket.ID())

	sellTicket, err := eng.Join(sellIntent)
	if err != nil {
		log.Fatalf("Failed to join sell intent: %v", err)
	}
	fmt.Printf("Submitted sell intent: %s\n", sellTicket.ID())

	// Wait for match
	time.Sleep(500 * time.Millisecond)

	// Example 2: Intent cancellation
	fmt.Println("\n=== Example 2: Cancellation ===")

	cancelIntent := matchloop.Intent{
		ID:        "cancel-001",
		Type:      matchloop.IntentBuy,
		Key:       "ETH-USD",
		Priority:  3000,
		Timestamp: time.Now(),
	}

	ticket, err := eng.Join(cancelIntent)
	if err != nil {
		log.Fatalf("Failed to join cancel intent: %v", err)
	}
	fmt.Printf("Submitted intent: %s\n", ticket.ID())

	// Cancel after a short delay
	time.Sleep(100 * time.Millisecond)
	if ticket.Cancel() {
		fmt.Printf("Successfully cancelled intent: %s\n", ticket.ID())
	}

	// Example 3: High-volume submission
	fmt.Println("\n=== Example 3: High Volume ===")

	start := time.Now()
	successCount := 0

	for i := 0; i < 100; i++ {
		intent := matchloop.Intent{
			ID:        fmt.Sprintf("intent-%03d", i),
			Type:      matchloop.IntentType(i%2 + 1), // Alternate between Buy and Sell
			Key:       "HIGH-VOL",
			Priority:  1000 + i,
			Timestamp: time.Now(),
		}

		if _, err := eng.Join(intent); err != nil {
			if err == matchloop.ErrQueueFull {
				fmt.Printf("Queue full at intent %d\n", i)
				break
			}
			log.Printf("Error submitting intent %d: %v", i, err)
		} else {
			successCount++
		}
	}

	elapsed := time.Since(start)
	fmt.Printf("Submitted %d intents in %v (%.0f intents/sec)\n",
		successCount, elapsed, float64(successCount)/elapsed.Seconds())

	// Wait for matches to process
	time.Sleep(1 * time.Second)

	// Example 4: Metrics
	fmt.Println("\n=== Example 4: Metrics ===")
	metrics := eng.GetMetrics()
	fmt.Printf("Intents Added:     %d\n", metrics.IntentsAdded)
	fmt.Printf("Intents Matched:   %d\n", metrics.IntentsMatched)
	fmt.Printf("Intents Cancelled: %d\n", metrics.IntentsCancelled)
	fmt.Printf("Matches Created:   %d\n", metrics.MatchesCreated)
	fmt.Printf("Avg Match Latency: %v\n", time.Duration(metrics.AvgMatchLatencyNs))
	fmt.Printf("Current Queue:     %d\n", metrics.CurrentQueueDepth)
	fmt.Printf("Event Queue:       %d\n", metrics.EventQueueDepth)

	// Example 5: Timeout behavior
	fmt.Println("\n=== Example 5: Timeout ===")

	timeoutIntent := matchloop.Intent{
		ID:        "timeout-001",
		Type:      matchloop.IntentBuy,
		Key:       "TIMEOUT-TEST",
		Priority:  1000,
		Timestamp: time.Now(),
	}

	timeoutTicket, err := eng.Join(timeoutIntent)
	if err != nil {
		log.Fatalf("Failed to join timeout intent: %v", err)
	}
	fmt.Printf("Submitted intent with 5s timeout: %s\n", timeoutTicket.ID())
	fmt.Println("Waiting for timeout...")

	select {
	case <-timeoutTicket.Done():
		fmt.Println("Intent completed (matched or timed out)")
	case <-time.After(6 * time.Second):
		fmt.Println("Test timeout exceeded")
	}

	// Final metrics
	time.Sleep(500 * time.Millisecond)
	fmt.Println("\n=== Final Metrics ===")
	finalMetrics := eng.GetMetrics()
	fmt.Printf("Total Intents:     %d\n", finalMetrics.IntentsAdded)
	fmt.Printf("Total Matches:     %d\n", finalMetrics.MatchesCreated)
	fmt.Printf("Total Matched:     %d\n", finalMetrics.IntentsMatched)
	fmt.Printf("Total Cancelled:   %d\n", finalMetrics.IntentsCancelled)
	fmt.Printf("Total Timed Out:   %d\n", finalMetrics.IntentsTimedOut)
	fmt.Printf("Pending:           %d\n", finalMetrics.CurrentQueueDepth)

	matchRate := float64(finalMetrics.IntentsMatched) / float64(finalMetrics.IntentsAdded) * 100
	fmt.Printf("Match Rate:        %.1f%%\n", matchRate)
}
