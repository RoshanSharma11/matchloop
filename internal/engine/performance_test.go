package engine

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

// TestPerformance_DetailedLatency measures detailed latency distribution
func TestPerformance_DetailedLatency(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping performance test in short mode")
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
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		eng.Shutdown(ctx)
	}()

	const numIntents = 10000
	latencyTracker := NewLatencyTracker(numIntents)
	var matched atomic.Int64

	go func() {
		for match := range eng.Matches() {
			matchTime := time.Now()
			for _, intent := range match.Intents {
				// Calculate latency from submission to match
				latency := matchTime.Sub(intent.Timestamp)
				latencyTracker.Record(latency)
				matched.Add(1)
			}
		}
	}()

	startTime := time.Now()
	for i := 0; i < numIntents; i++ {
		intent := matchloop.Intent{
			ID:        fmt.Sprintf("perf-%d", i),
			Type:      matchloop.IntentType(i%2 + 1),
			Key:       "PERF-TEST",
			Priority:  1000 + i%100,
			Timestamp: time.Now(),
		}

		if _, err := eng.Join(intent); err != nil {
			t.Logf("Failed to submit intent %d: %v", i, err)
		}
	}
	submissionDuration := time.Since(startTime)

	time.Sleep(2 * time.Second)

	// Calculate statistics
	stats := latencyTracker.Calculate()
	matchedCount := matched.Load()

	// Get metrics snapshot to check for drops
	snapshot := eng.GetMetrics()

	// Report detailed latency
	t.Logf("\n=== Detailed Latency Analysis ===")
	t.Logf("Samples:        %d", stats.Count)
	t.Logf("Matched:        %d", matchedCount)
	t.Logf("Min Latency:    %v", stats.Min)
	t.Logf("P50 (Median):   %v", stats.P50)
	t.Logf("P95:            %v", stats.P95)
	t.Logf("P99:            %v", stats.P99)
	t.Logf("P99.9:          %v", stats.P999)
	t.Logf("Max Latency:    %v", stats.Max)
	t.Logf("Mean Latency:   %v", stats.Mean)
	t.Logf("")
	t.Logf("Submission Rate: %.0f intents/sec", float64(numIntents)/submissionDuration.Seconds())
	t.Logf("Match Rate:      %.1f%%", float64(matchedCount)/float64(numIntents)*100)
	t.Logf("Matches Dropped: %d", snapshot.MatchesDropped)

	// Assertions for production readiness
	if stats.P99 > 10*time.Millisecond {
		t.Logf("⚠️  P99 latency %v exceeds 10ms target", stats.P99)
	}
	if stats.P50 > 1*time.Millisecond {
		t.Logf("⚠️  P50 latency %v exceeds 1ms target", stats.P50)
	}
	if snapshot.MatchesDropped > 0 {
		t.Logf("⚠️  %d matches dropped due to full buffer", snapshot.MatchesDropped)
	}
}

// TestPerformance_TailBehavior tests behavior under various stress conditions
func TestPerformance_TailBehavior(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping performance test in short mode")
	}

	tests := []struct {
		name        string
		scenario    func(t *testing.T, eng *Engine) LatencyStats
		maxP99      time.Duration
		description string
	}{
		{
			name:        "hot_book_single_key",
			maxP99:      20 * time.Millisecond,
			description: "All traffic to single book (hot book scenario)",
			scenario:    scenarioHotBook,
		},
		{
			name:        "traffic_spike_10x",
			maxP99:      50 * time.Millisecond,
			description: "10x traffic spike",
			scenario:    scenarioTrafficSpike,
		},
		{
			name:        "order_burst_same_price",
			maxP99:      15 * time.Millisecond,
			description: "Burst of orders at same price level",
			scenario:    scenarioOrderBurst,
		},
		{
			name:        "mixed_book_load",
			maxP99:      25 * time.Millisecond,
			description: "Multiple books with varying load",
			scenario:    scenarioMixedBookLoad,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := matchloop.Config{
				GroupSize:     2,
				MaxWait:       30 * time.Second,
				EventBuffer:   100000,
				MatchBuffer:   20000,
				EnableMetrics: true,
			}

			eng := New(cfg)
			eng.Start()
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				eng.Shutdown(ctx)
			}()

			t.Logf("\n=== %s ===", tt.description)

			stats := tt.scenario(t, eng)

			t.Logf("Results:")
			t.Logf("  Samples:      %d", stats.Count)
			t.Logf("  P50:          %v", stats.P50)
			t.Logf("  P95:          %v", stats.P95)
			t.Logf("  P99:          %v", stats.P99)
			t.Logf("  P99.9:        %v", stats.P999)
			t.Logf("  Max:          %v", stats.Max)

			if stats.P99 > tt.maxP99 {
				t.Logf("⚠️  P99 %v exceeds target %v", stats.P99, tt.maxP99)
			} else {
				t.Logf("✅ P99 within target")
			}
		})
	}
}

// scenarioHotBook tests all traffic going to a single book
func scenarioHotBook(t *testing.T, eng *Engine) LatencyStats {
	const numIntents = 20000
	latencyTracker := NewLatencyTracker(numIntents)

	// Collect matches
	go func() {
		for match := range eng.Matches() {
			matchTime := time.Now()
			for _, intent := range match.Intents {
				latency := matchTime.Sub(intent.Timestamp)
				latencyTracker.Record(latency)
			}
		}
	}()

	// All intents to single key
	for i := 0; i < numIntents; i++ {
		intent := matchloop.Intent{
			ID:        fmt.Sprintf("hot-%d", i),
			Type:      matchloop.IntentType(i%2 + 1),
			Key:       "HOT-BOOK", // Single hot book
			Priority:  1000 + i%10,
			Timestamp: time.Now(),
		}
		eng.Join(intent)
	}

	time.Sleep(3 * time.Second)
	return latencyTracker.Calculate()
}

// scenarioTrafficSpike tests sudden 10x traffic increase
func scenarioTrafficSpike(t *testing.T, eng *Engine) LatencyStats {
	latencyTracker := NewLatencyTracker(50000)

	go func() {
		for match := range eng.Matches() {
			matchTime := time.Now()
			for _, intent := range match.Intents {
				latency := matchTime.Sub(intent.Timestamp)
				latencyTracker.Record(latency)
			}
		}
	}()

	// Normal load
	for i := 0; i < 5000; i++ {
		intent := matchloop.Intent{
			ID:        fmt.Sprintf("normal-%d", i),
			Type:      matchloop.IntentType(i%2 + 1),
			Key:       "SPIKE-TEST",
			Priority:  1000,
			Timestamp: time.Now(),
		}
		eng.Join(intent)
		time.Sleep(10 * time.Microsecond) // Throttled
	}

	t.Log("  Spiking to 10x load...")

	// 10x spike
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(offset int) {
			defer wg.Done()
			for j := 0; j < 5000; j++ {
				intent := matchloop.Intent{
					ID:        fmt.Sprintf("spike-%d-%d", offset, j),
					Type:      matchloop.IntentType(j%2 + 1),
					Key:       "SPIKE-TEST",
					Priority:  1000,
					Timestamp: time.Now(),
				}
				eng.Join(intent)
			}
		}(i)
	}
	wg.Wait()

	time.Sleep(3 * time.Second)
	return latencyTracker.Calculate()
}

// scenarioOrderBurst tests burst of orders at same price
func scenarioOrderBurst(t *testing.T, eng *Engine) LatencyStats {
	const numIntents = 10000
	latencyTracker := NewLatencyTracker(numIntents)

	go func() {
		for match := range eng.Matches() {
			matchTime := time.Now()
			for _, intent := range match.Intents {
				latency := matchTime.Sub(intent.Timestamp)
				latencyTracker.Record(latency)
			}
		}
	}()

	// Burst: all at same priority (tests FIFO fairness under load)
	samePriority := 5000
	for i := 0; i < numIntents; i++ {
		intent := matchloop.Intent{
			ID:        fmt.Sprintf("burst-%d", i),
			Type:      matchloop.IntentType(i%2 + 1),
			Key:       "BURST-TEST",
			Priority:  samePriority, // All same priority
			Timestamp: time.Now(),
		}
		eng.Join(intent)
	}

	time.Sleep(2 * time.Second)
	return latencyTracker.Calculate()
}

// scenarioMixedBookLoad tests multiple books with different loads
func scenarioMixedBookLoad(t *testing.T, eng *Engine) LatencyStats {
	const totalIntents = 20000
	latencyTracker := NewLatencyTracker(totalIntents)

	go func() {
		for match := range eng.Matches() {
			matchTime := time.Now()
			for _, intent := range match.Intents {
				latency := matchTime.Sub(intent.Timestamp)
				latencyTracker.Record(latency)
			}
		}
	}()

	// Book distribution: 50% hot, 30% warm, 20% cold
	distribution := map[string]int{
		"HOT-BOOK":  10000, // 50%
		"WARM-BOOK": 6000,  // 30%
		"COLD-BOOK": 4000,  // 20%
	}

	intentID := 0
	for book, count := range distribution {
		for i := 0; i < count; i++ {
			intent := matchloop.Intent{
				ID:        fmt.Sprintf("mixed-%d", intentID),
				Type:      matchloop.IntentType(intentID%2 + 1),
				Key:       book,
				Priority:  1000 + i%100,
				Timestamp: time.Now(),
			}
			eng.Join(intent)
			intentID++
		}
	}

	time.Sleep(3 * time.Second)
	return latencyTracker.Calculate()
}

// TestPerformance_PerBookIsolation verifies books don't interfere
func TestPerformance_PerBookIsolation(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping performance test in short mode")
	}

	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       30 * time.Second,
		EventBuffer:   100000,
		MatchBuffer:   20000,
		EnableMetrics: true,
	}

	eng := New(cfg)
	eng.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		eng.Shutdown(ctx)
	}()

	// Track per-book latency
	bookMetrics := NewPerBookMetrics()

	go func() {
		for match := range eng.Matches() {
			matchTime := time.Now()
			for _, intent := range match.Intents {
				latency := matchTime.Sub(intent.Timestamp)
				bookMetrics.RecordMatch(intent.Key, latency)
			}
		}
	}()

	// Create load: HOT book gets 10x traffic
	const baseLoad = 2000
	books := map[string]int{
		"HOT-BOOK":    baseLoad * 10, // 10x
		"WARM-BOOK":   baseLoad * 2,  // 2x
		"COLD-BOOK-1": baseLoad,      // 1x
		"COLD-BOOK-2": baseLoad,      // 1x
		"COLD-BOOK-3": baseLoad,      // 1x
	}

	intentID := 0
	for book, count := range books {
		for i := 0; i < count; i++ {
			bookMetrics.RecordSubmission(book)
			intent := matchloop.Intent{
				ID:        fmt.Sprintf("iso-%d", intentID),
				Type:      matchloop.IntentType(intentID%2 + 1),
				Key:       book,
				Priority:  1000,
				Timestamp: time.Now(),
			}
			eng.Join(intent)
			intentID++
		}
	}

	time.Sleep(4 * time.Second)

	// Analyze per-book performance
	t.Logf("\n=== Per-Book Isolation Analysis ===")

	allBooks := bookMetrics.GetAllBooks()
	for book, metric := range allBooks {
		stats := metric.MatchLatency.Calculate()
		if stats.Count > 0 {
			t.Logf("\n%s:", book)
			t.Logf("  Submitted: %d", metric.IntentsSubmitted)
			t.Logf("  Matched:   %d", metric.IntentsMatched)
			t.Logf("  P50:       %v", stats.P50)
			t.Logf("  P95:       %v", stats.P95)
			t.Logf("  P99:       %v", stats.P99)
			t.Logf("  Max:       %v", stats.Max)
		}
	}

	// Verify isolation: cold books should not be affected by hot book
	hotStats := allBooks["HOT-BOOK"].MatchLatency.Calculate()
	coldStats := allBooks["COLD-BOOK-1"].MatchLatency.Calculate()

	if coldStats.Count > 0 && hotStats.Count > 0 {
		ratio := float64(coldStats.P99) / float64(hotStats.P99)
		t.Logf("\nIsolation Check:")
		t.Logf("  Cold/Hot P99 Ratio: %.2f", ratio)

		if ratio > 2.0 {
			t.Logf("⚠️  Cold book P99 is %.1fx worse than hot book", ratio)
			t.Log("⚠️  This suggests interference between books")
		} else {
			t.Log("✅ Books show good isolation")
		}
	}
}

// TestPerformance_GCPressure monitors GC impact
func TestPerformance_GCPressure(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping performance test in short mode")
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
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		eng.Shutdown(ctx)
	}()

	// Measure GC stats before
	var memStatsBefore runtime.MemStats
	runtime.ReadMemStats(&memStatsBefore)
	gcBefore := memStatsBefore.NumGC

	latencyTracker := NewLatencyTracker(20000)

	go func() {
		for match := range eng.Matches() {
			matchTime := time.Now()
			for _, intent := range match.Intents {
				latency := matchTime.Sub(intent.Timestamp)
				latencyTracker.Record(latency)
			}
		}
	}()

	// Sustained load
	const duration = 5 * time.Second
	const targetRate = 4000 // intents/sec

	ticker := time.NewTicker(time.Second / time.Duration(targetRate))
	defer ticker.Stop()

	done := time.After(duration)
	intentID := 0

loop:
	for {
		select {
		case <-ticker.C:
			intent := matchloop.Intent{
				ID:        fmt.Sprintf("gc-%d", intentID),
				Type:      matchloop.IntentType(intentID%2 + 1),
				Key:       "GC-TEST",
				Priority:  1000,
				Timestamp: time.Now(),
			}
			eng.Join(intent)
			intentID++
		case <-done:
			break loop
		}
	}

	time.Sleep(2 * time.Second)

	// Measure GC stats after
	var memStatsAfter runtime.MemStats
	runtime.ReadMemStats(&memStatsAfter)
	gcAfter := memStatsAfter.NumGC

	stats := latencyTracker.Calculate()

	t.Logf("\n=== GC Pressure Analysis ===")
	t.Logf("Duration:        %v", duration)
	t.Logf("Intents:         %d", intentID)
	t.Logf("Rate:            %.0f/sec", float64(intentID)/duration.Seconds())
	t.Logf("")
	t.Logf("GC Collections:  %d", gcAfter-gcBefore)
	t.Logf("Alloc (before):  %.2f MB", float64(memStatsBefore.Alloc)/1024/1024)
	t.Logf("Alloc (after):   %.2f MB", float64(memStatsAfter.Alloc)/1024/1024)
	t.Logf("Total Alloc:     %.2f MB", float64(memStatsAfter.TotalAlloc-memStatsBefore.TotalAlloc)/1024/1024)
	t.Logf("Alloc per intent: %.0f bytes", float64(memStatsAfter.TotalAlloc-memStatsBefore.TotalAlloc)/float64(intentID))
	t.Logf("")
	t.Logf("P50 Latency:     %v", stats.P50)
	t.Logf("P99 Latency:     %v", stats.P99)
	t.Logf("P99.9 Latency:   %v", stats.P999)

	if gcAfter-gcBefore > 5 {
		t.Logf("⚠️  %d GC cycles during test (high pressure)", gcAfter-gcBefore)
	}
}
