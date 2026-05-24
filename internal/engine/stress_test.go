package engine

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

// TestStress_HighVolumeConcurrent tests engine under high concurrent load
func TestStress_HighVolumeConcurrent(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping stress test in short mode")
	}

	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       30 * time.Second,
		EventBuffer:   50000,
		MatchBuffer:   10000,
		EnableMetrics: true,
	}

	eng := New(cfg)
	eng.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		eng.Shutdown(ctx)
	}()

	const (
		numProducers       = 50
		intentsPerProducer = 1000
		totalIntents       = numProducers * intentsPerProducer
	)

	var (
		submitted  atomic.Int64
		matched    atomic.Int64
		cancelled  atomic.Int64
		queueFull  atomic.Int64
		mu         sync.Mutex
		allIntents = make(map[string]bool)
	)

	startTime := time.Now()

	matchWg := sync.WaitGroup{}
	matchWg.Add(1)
	go func() {
		defer matchWg.Done()
		for match := range eng.Matches() {
			matched.Add(int64(len(match.Intents)))
		}
	}()

	// Launch producers
	producerWg := sync.WaitGroup{}
	for i := 0; i < numProducers; i++ {
		producerWg.Add(1)
		go func(producerID int) {
			defer producerWg.Done()

			for j := 0; j < intentsPerProducer; j++ {
				intentID := fmt.Sprintf("p%d-i%d", producerID, j)

				intent := matchloop.Intent{
					ID:        intentID,
					Type:      matchloop.IntentType(rand.Intn(2) + 1),
					Key:       fmt.Sprintf("MARKET-%d", rand.Intn(5)),
					Priority:  rand.Intn(1000),
					Timestamp: time.Now(),
				}

				mu.Lock()
				allIntents[intentID] = true
				mu.Unlock()

				ticket, err := eng.Join(intent)
				if err != nil {
					if err == matchloop.ErrQueueFull {
						queueFull.Add(1)
					}
					continue
				}

				submitted.Add(1)

				// Randomly cancel some
				if rand.Float64() < 0.1 { // 10% cancel rate
					go func() {
						time.Sleep(time.Duration(rand.Intn(50)) * time.Millisecond)
						if ticket.Cancel() {
							cancelled.Add(1)
						}
					}()
				}
			}
		}(i)
	}

	producerWg.Wait()
	duration := time.Since(startTime)

	// Wait for processing
	time.Sleep(3 * time.Second)

	// Shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	eng.Shutdown(ctx)
	cancel()

	matchWg.Wait()

	metrics := eng.GetMetrics()

	// Report results
	t.Logf("=== Stress Test Results ===")
	t.Logf("Duration:          %v", duration)
	t.Logf("Total Intents:     %d", totalIntents)
	t.Logf("Submitted:         %d", submitted.Load())
	t.Logf("Matched:           %d", matched.Load())
	t.Logf("Cancelled:         %d", cancelled.Load())
	t.Logf("Queue Full:        %d", queueFull.Load())
	t.Logf("Throughput:        %.0f intents/sec", float64(submitted.Load())/duration.Seconds())
	t.Logf("")
	t.Logf("Engine Metrics:")
	t.Logf("  Added:           %d", metrics.IntentsAdded)
	t.Logf("  Matched:         %d", metrics.IntentsMatched)
	t.Logf("  Cancelled:       %d", metrics.IntentsCancelled)
	t.Logf("  Timed Out:       %d", metrics.IntentsTimedOut)
	t.Logf("  Match Rate:      %.1f%%", float64(metrics.IntentsMatched)/float64(metrics.IntentsAdded)*100)

	// Verify invariant 1
	totalAccounted := metrics.IntentsMatched + metrics.IntentsCancelled + metrics.IntentsTimedOut
	if totalAccounted != metrics.IntentsAdded {
		t.Errorf("Invariant violation: %d added != %d accounted for",
			metrics.IntentsAdded, totalAccounted)
	}

	// Performance assertion
	if duration.Seconds() > 0 {
		throughput := float64(submitted.Load()) / duration.Seconds()
		if throughput < 10000 {
			t.Logf("Warning: Throughput %.0f/sec is below expected 10K/sec", throughput)
		}
	}
}

// TestStress_RapidCancellation tests rapid cancellation patterns
func TestStress_RapidCancellation(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping stress test in short mode")
	}

	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       30 * time.Second,
		EventBuffer:   10000,
		MatchBuffer:   1000,
		EnableMetrics: true,
	}

	eng := New(cfg)
	eng.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		eng.Shutdown(ctx)
	}()

	const numIntents = 1000

	var (
		submitted      atomic.Int64
		cancelAttempts atomic.Int64
		cancelSuccess  atomic.Int64
	)

	// Collect matches
	go func() {
		for range eng.Matches() {
			// Just drain
		}
	}()

	// Submit and immediately cancel
	var wg sync.WaitGroup
	for i := 0; i < numIntents; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			intent := matchloop.Intent{
				ID:        fmt.Sprintf("cancel-%d", id),
				Type:      matchloop.IntentType(id%2 + 1),
				Key:       "TEST",
				Priority:  1000,
				Timestamp: time.Now(),
			}

			ticket, err := eng.Join(intent)
			if err != nil {
				return
			}

			submitted.Add(1)

			// Cancel immediately
			cancelAttempts.Add(1)
			if ticket.Cancel() {
				cancelSuccess.Add(1)
			}
		}(i)
	}

	wg.Wait()
	time.Sleep(1 * time.Second)

	metrics := eng.GetMetrics()

	t.Logf("=== Rapid Cancellation Test ===")
	t.Logf("Submitted:         %d", submitted.Load())
	t.Logf("Cancel Attempts:   %d", cancelAttempts.Load())
	t.Logf("Cancel Success:    %d", cancelSuccess.Load())
	t.Logf("Engine Cancelled:  %d", metrics.IntentsCancelled)
	t.Logf("Engine Matched:    %d", metrics.IntentsMatched)

	// Most should be cancelled
	if metrics.IntentsCancelled < uint64(submitted.Load())/2 {
		t.Logf("Warning: Expected more cancellations, got %d from %d submitted",
			metrics.IntentsCancelled, submitted.Load())
	}

	// Verify invariant
	totalAccounted := metrics.IntentsMatched + metrics.IntentsCancelled + metrics.IntentsTimedOut
	if totalAccounted != metrics.IntentsAdded {
		t.Errorf("Invariant violation: %d added != %d accounted",
			metrics.IntentsAdded, totalAccounted)
	}
}

// TestStress_TimeoutStorm tests many concurrent timeouts
func TestStress_TimeoutStorm(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping stress test in short mode")
	}

	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       200 * time.Millisecond,
		EventBuffer:   10000,
		MatchBuffer:   1000,
		EnableMetrics: true,
	}

	eng := New(cfg)
	eng.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		eng.Shutdown(ctx)
	}()

	const numIntents = 1000

	var submitted atomic.Int64

	// Collect matches
	go func() {
		for range eng.Matches() {
			// Just drain
		}
	}()

	// Submit many unmatched intents (all same type, won't match)
	var wg sync.WaitGroup
	for i := 0; i < numIntents; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			intent := matchloop.Intent{
				ID:        fmt.Sprintf("timeout-%d", id),
				Type:      matchloop.IntentBuy, // All same type - won't match
				Key:       "TEST",
				Priority:  id,
				Timestamp: time.Now(),
			}

			if _, err := eng.Join(intent); err == nil {
				submitted.Add(1)
			}
		}(i)
	}

	wg.Wait()

	// Wait for all to timeout
	time.Sleep(1 * time.Second)

	metrics := eng.GetMetrics()

	t.Logf("=== Timeout Storm Test ===")
	t.Logf("Submitted:    %d", submitted.Load())
	t.Logf("Timed Out:    %d", metrics.IntentsTimedOut)
	t.Logf("Matched:      %d", metrics.IntentsMatched)

	// Most should timeout (all same type)
	if metrics.IntentsTimedOut < uint64(submitted.Load())/2 {
		t.Errorf("Expected more timeouts, got %d from %d submitted",
			metrics.IntentsTimedOut, submitted.Load())
	}

	// Verify invariant
	totalAccounted := metrics.IntentsMatched + metrics.IntentsCancelled + metrics.IntentsTimedOut
	if totalAccounted != metrics.IntentsAdded {
		t.Errorf("Invariant violation: %d added != %d accounted",
			metrics.IntentsAdded, totalAccounted)
	}
}

// TestStress_MixedWorkload tests realistic mixed workload
func TestStress_MixedWorkload(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping stress test in short mode")
	}

	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       5 * time.Second,
		EventBuffer:   20000,
		MatchBuffer:   5000,
		EnableMetrics: true,
	}

	eng := New(cfg)
	eng.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		eng.Shutdown(ctx)
	}()

	const (
		duration     = 5 * time.Second
		numProducers = 20
	)

	var (
		submitted atomic.Int64
		matched   atomic.Int64
		cancelled atomic.Int64
	)

	startTime := time.Now()
	stopCh := make(chan struct{})

	// Collect matches
	go func() {
		for match := range eng.Matches() {
			matched.Add(int64(len(match.Intents)))
		}
	}()

	// Launch producers with mixed behavior
	var wg sync.WaitGroup
	for i := 0; i < numProducers; i++ {
		wg.Add(1)
		go func(producerID int) {
			defer wg.Done()

			intentID := 0
			for {
				select {
				case <-stopCh:
					return
				default:
				}

				intent := matchloop.Intent{
					ID:        fmt.Sprintf("p%d-i%d", producerID, intentID),
					Type:      matchloop.IntentType(rand.Intn(2) + 1),
					Key:       fmt.Sprintf("MARKET-%d", rand.Intn(3)),
					Priority:  rand.Intn(100),
					Timestamp: time.Now(),
				}
				intentID++

				ticket, err := eng.Join(intent)
				if err != nil {
					time.Sleep(1 * time.Millisecond)
					continue
				}

				submitted.Add(1)

				// Mixed behaviors
				behavior := rand.Float64()
				if behavior < 0.1 { // 10% cancel quickly
					go func() {
						time.Sleep(10 * time.Millisecond)
						if ticket.Cancel() {
							cancelled.Add(1)
						}
					}()
				} else if behavior < 0.2 { // 10% cancel slowly
					go func() {
						time.Sleep(100 * time.Millisecond)
						if ticket.Cancel() {
							cancelled.Add(1)
						}
					}()
				}
				// 80% just wait for match or timeout

				// Rate limiting
				time.Sleep(time.Duration(rand.Intn(10)) * time.Millisecond)
			}
		}(i)
	}

	// Run for duration
	time.Sleep(duration)
	close(stopCh)
	wg.Wait()

	elapsed := time.Since(startTime)

	// Wait for processing - important for final accounting
	time.Sleep(5 * time.Second)

	// Shutdown engine to ensure all pending intents are processed
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	eng.Shutdown(ctx)
	cancel()

	metrics := eng.GetMetrics()

	t.Logf("=== Mixed Workload Test ===")
	t.Logf("Duration:          %v", elapsed)
	t.Logf("Submitted:         %d", submitted.Load())
	t.Logf("Matched:           %d", matched.Load())
	t.Logf("Cancelled:         %d", cancelled.Load())
	t.Logf("Throughput:        %.0f intents/sec", float64(submitted.Load())/elapsed.Seconds())
	t.Logf("")
	t.Logf("Engine Metrics:")
	t.Logf("  Added:           %d", metrics.IntentsAdded)
	t.Logf("  Matched:         %d", metrics.IntentsMatched)
	t.Logf("  Cancelled:       %d", metrics.IntentsCancelled)
	t.Logf("  Timed Out:       %d", metrics.IntentsTimedOut)
	t.Logf("  Match Rate:      %.1f%%", float64(metrics.IntentsMatched)/float64(metrics.IntentsAdded)*100)
	t.Logf("  Avg Latency:     %v", time.Duration(metrics.AvgMatchLatencyNs))

	// Verify invariant
	totalAccounted := metrics.IntentsMatched + metrics.IntentsCancelled + metrics.IntentsTimedOut
	if totalAccounted != metrics.IntentsAdded {
		t.Errorf("Invariant violation: %d added != %d accounted",
			metrics.IntentsAdded, totalAccounted)
	}
}
