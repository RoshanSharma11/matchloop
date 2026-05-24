package router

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

// BenchmarkRouterEngine_Throughput measures aggregate throughput with N engines
func BenchmarkRouterEngine_Throughput(b *testing.B) {
	engineCounts := []int{1, 2, 4, 8, 16}

	for _, numEngines := range engineCounts {
		b.Run(fmt.Sprintf("engines=%d", numEngines), func(b *testing.B) {
			cfg := matchloop.Config{
				GroupSize:     2,
				MaxWait:       30 * time.Second,
				EventBuffer:   50000,
				MatchBuffer:   10000,
				EnableMetrics: true,
			}

			re := NewRouterEngine(cfg, numEngines)
			re.Start()
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				re.Shutdown(ctx)
			}()

			// Consume matches
			go func() {
				for range re.Matches() {
				}
			}()

			// Pre-generate intents to avoid allocation overhead in benchmark
			intents := make([]matchloop.Intent, b.N)
			for i := 0; i < b.N; i++ {
				intents[i] = matchloop.Intent{
					ID:        fmt.Sprintf("perf-%d", i),
					Type:      matchloop.IntentType(i%2 + 1),
					Key:       fmt.Sprintf("KEY-%d", i%100), // 100 different keys
					Priority:  1000 + i%100,
					Timestamp: time.Now(),
				}
			}

			b.ResetTimer()
			b.ReportAllocs()

			for i := 0; i < b.N; i++ {
				re.Join(intents[i])
			}

			// Wait a bit for processing
			time.Sleep(100 * time.Millisecond)
		})
	}
}

// BenchmarkRouterEngine_Scalability measures linear scalability
func BenchmarkRouterEngine_Scalability(b *testing.B) {
	if testing.Short() {
		b.Skip("Skipping scalability benchmark in short mode")
	}

	engineCounts := []int{1, 2, 4, 8, 16}
	const numIntents = 100000

	for _, numEngines := range engineCounts {
		b.Run(fmt.Sprintf("%d_engines", numEngines), func(b *testing.B) {
			cfg := matchloop.Config{
				GroupSize:     2,
				MaxWait:       30 * time.Second,
				EventBuffer:   50000,
				MatchBuffer:   10000,
				EnableMetrics: true,
			}

			re := NewRouterEngine(cfg, numEngines)
			re.Start()
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				re.Shutdown(ctx)
			}()

			var matched atomic.Int64
			go func() {
				for range re.Matches() {
					matched.Add(1)
				}
			}()

			b.ResetTimer()

			for n := 0; n < b.N; n++ {
				matched.Store(0)
				startTime := time.Now()

				for i := 0; i < numIntents; i++ {
					intent := matchloop.Intent{
						ID:        fmt.Sprintf("scale-%d-%d", n, i),
						Type:      matchloop.IntentType(i%2 + 1),
						Key:       fmt.Sprintf("KEY-%d", i%50), // 50 keys
						Priority:  1000,
						Timestamp: time.Now(),
					}

					if _, err := re.Join(intent); err != nil {
						b.Fatalf("failed to join: %v", err)
					}
				}

				elapsed := time.Since(startTime)
				throughput := float64(numIntents) / elapsed.Seconds()

				// Wait for matches
				time.Sleep(500 * time.Millisecond)
				matchCount := matched.Load()

				b.ReportMetric(throughput, "intents/sec")
				b.ReportMetric(float64(matchCount), "matches")
				b.ReportMetric(elapsed.Seconds()*1000, "submit_ms")
			}
		})
	}
}

// BenchmarkRouterEngine_ConcurrentSubmit measures concurrent submission performance
func BenchmarkRouterEngine_ConcurrentSubmit(b *testing.B) {
	engineCounts := []int{1, 2, 4, 8}
	concurrencyLevels := []int{1, 10, 100}

	for _, numEngines := range engineCounts {
		for _, concurrency := range concurrencyLevels {
			name := fmt.Sprintf("engines=%d/goroutines=%d", numEngines, concurrency)
			b.Run(name, func(b *testing.B) {
				cfg := matchloop.Config{
					GroupSize:     2,
					MaxWait:       30 * time.Second,
					EventBuffer:   50000,
					MatchBuffer:   10000,
					EnableMetrics: true,
				}

				re := NewRouterEngine(cfg, numEngines)
				re.Start()
				defer func() {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					re.Shutdown(ctx)
				}()

				go func() {
					for range re.Matches() {
					}
				}()

				b.ResetTimer()
				b.ReportAllocs()

				var wg sync.WaitGroup
				intentsPerGoroutine := b.N / concurrency

				for g := 0; g < concurrency; g++ {
					wg.Add(1)
					go func(gid int) {
						defer wg.Done()

						for i := 0; i < intentsPerGoroutine; i++ {
							intent := matchloop.Intent{
								ID:        fmt.Sprintf("g%d-i%d", gid, i),
								Type:      matchloop.IntentType(i%2 + 1),
								Key:       fmt.Sprintf("KEY-%d", i%10),
								Priority:  1000,
								Timestamp: time.Now(),
							}
							re.Join(intent)
						}
					}(g)
				}

				wg.Wait()
			})
		}
	}
}

// BenchmarkRouterEngine_LoadBalance tests load distribution
func BenchmarkRouterEngine_LoadBalance(b *testing.B) {
	if testing.Short() {
		b.Skip("Skipping load balance benchmark in short mode")
	}

	numEngines := 8
	numKeys := 1000
	const intentsPerKey = 100

	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       30 * time.Second,
		EventBuffer:   50000,
		MatchBuffer:   10000,
		EnableMetrics: true,
	}

	re := NewRouterEngine(cfg, numEngines)
	re.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		re.Shutdown(ctx)
	}()

	go func() {
		for range re.Matches() {
		}
	}()

	b.ResetTimer()

	for n := 0; n < b.N; n++ {
		for k := 0; k < numKeys; k++ {
			key := fmt.Sprintf("KEY-%d", k)

			for i := 0; i < intentsPerKey; i++ {
				intent := matchloop.Intent{
					ID:        fmt.Sprintf("%s-%d-%d", key, n, i),
					Type:      matchloop.IntentType(i%2 + 1),
					Key:       key,
					Priority:  1000,
					Timestamp: time.Now(),
				}
				re.Join(intent)
			}
		}
	}

	b.StopTimer()

	// Check load distribution
	metrics := re.GetEngineMetrics()
	var total uint64
	var min, max uint64 = ^uint64(0), 0

	for _, m := range metrics {
		total += m.IntentsAdded
		if m.IntentsAdded < min {
			min = m.IntentsAdded
		}
		if m.IntentsAdded > max {
			max = m.IntentsAdded
		}
	}

	avgPerEngine := float64(total) / float64(numEngines)
	variance := (float64(max) - float64(min)) / avgPerEngine * 100

	b.ReportMetric(avgPerEngine, "avg/engine")
	b.ReportMetric(variance, "variance%")
}

// BenchmarkRouterEngine_LatencyP99 measures end-to-end latency percentiles
func BenchmarkRouterEngine_LatencyP99(b *testing.B) {
	if testing.Short() {
		b.Skip("Skipping latency benchmark in short mode")
	}

	engineCounts := []int{1, 2, 4, 8}

	for _, numEngines := range engineCounts {
		b.Run(fmt.Sprintf("%d_engines", numEngines), func(b *testing.B) {
			cfg := matchloop.Config{
				GroupSize:     2,
				MaxWait:       30 * time.Second,
				EventBuffer:   50000,
				MatchBuffer:   10000,
				EnableMetrics: true,
			}

			re := NewRouterEngine(cfg, numEngines)
			re.Start()
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				re.Shutdown(ctx)
			}()

			latencies := make([]time.Duration, 0, b.N)
			var mu sync.Mutex

			go func() {
				for match := range re.Matches() {
					matchTime := time.Now()
					for _, intent := range match.Intents {
						latency := matchTime.Sub(intent.Timestamp)
						mu.Lock()
						latencies = append(latencies, latency)
						mu.Unlock()
					}
				}
			}()

			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				intent := matchloop.Intent{
					ID:        fmt.Sprintf("latency-%d", i),
					Type:      matchloop.IntentType(i%2 + 1),
					Key:       "LATENCY-TEST",
					Priority:  1000,
					Timestamp: time.Now(),
				}
				re.Join(intent)
			}

			// Wait for all matches
			time.Sleep(2 * time.Second)

			b.StopTimer()

			if len(latencies) > 0 {
				// Calculate P99
				sorted := make([]time.Duration, len(latencies))
				copy(sorted, latencies)
				// Simple sort for demo
				for i := 0; i < len(sorted); i++ {
					for j := i + 1; j < len(sorted); j++ {
						if sorted[i] > sorted[j] {
							sorted[i], sorted[j] = sorted[j], sorted[i]
						}
					}
				}

				p99idx := int(float64(len(sorted)) * 0.99)
				if p99idx >= len(sorted) {
					p99idx = len(sorted) - 1
				}
				p99 := sorted[p99idx]

				b.ReportMetric(float64(p99.Microseconds()), "p99_us")
				b.ReportMetric(float64(sorted[len(sorted)/2].Microseconds()), "p50_us")
			}
		})
	}
}

// TestPerformance_DetailedScaling provides detailed scaling analysis
func TestPerformance_DetailedScaling(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping detailed scaling test in short mode")
	}

	engineCounts := []int{1, 2, 4, 8, 16}
	const numIntents = 100000

	results := make([]struct {
		engines          int
		throughput       float64
		matches          int64
		submissionTimeMs float64
		scalingFactor    float64
	}, len(engineCounts))

	var baseline float64

	for idx, numEngines := range engineCounts {
		cfg := matchloop.Config{
			GroupSize:     2,
			MaxWait:       30 * time.Second,
			EventBuffer:   50000,
			MatchBuffer:   10000,
			EnableMetrics: true,
		}

		re := NewRouterEngine(cfg, numEngines)
		re.Start()

		var matched atomic.Int64
		go func() {
			for range re.Matches() {
				matched.Add(1)
			}
		}()

		// Submit intents
		startTime := time.Now()
		for i := 0; i < numIntents; i++ {
			intent := matchloop.Intent{
				ID:        fmt.Sprintf("scale-%d-%d", numEngines, i),
				Type:      matchloop.IntentType(i%2 + 1),
				Key:       fmt.Sprintf("KEY-%d", i%100), // 100 keys
				Priority:  1000,
				Timestamp: time.Now(),
			}

			if _, err := re.Join(intent); err != nil {
				t.Logf("Warning: failed to submit intent %d: %v", i, err)
			}
		}
		submissionTime := time.Since(startTime)

		// Wait for matches
		time.Sleep(2 * time.Second)

		// Collect results
		throughput := float64(numIntents) / submissionTime.Seconds()
		matchCount := matched.Load()

		if idx == 0 {
			baseline = throughput
		}

		scalingFactor := throughput / baseline

		results[idx].engines = numEngines
		results[idx].throughput = throughput
		results[idx].matches = matchCount
		results[idx].submissionTimeMs = submissionTime.Seconds() * 1000
		results[idx].scalingFactor = scalingFactor

		// Shutdown
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		re.Shutdown(ctx)
		cancel()

		// Let system settle
		runtime.GC()
		time.Sleep(500 * time.Millisecond)
	}

	// Print results
	t.Logf("\n" + repeatChar('=', 80))
	t.Logf("MULTI-ENGINE SCALING ANALYSIS")
	t.Logf(repeatChar('=', 80))
	t.Logf("%-10s %-18s %-15s %-15s %-12s", "Engines", "Throughput", "Submit Time", "Matches", "Scaling")
	t.Logf("%-10s %-18s %-15s %-15s %-12s", "", "(intents/sec)", "(ms)", "", "Factor")
	t.Logf(repeatChar('-', 80))

	for _, r := range results {
		t.Logf("%-10d %-18.0f %-15.2f %-15d %.2fx",
			r.engines,
			r.throughput,
			r.submissionTimeMs,
			r.matches,
			r.scalingFactor,
		)
	}

	t.Logf(repeatChar('=', 80))
	t.Logf("\nBaseline (1 engine): %.0f intents/sec", baseline)
	t.Logf("Best scaling: %d engines at %.2fx", results[len(results)-1].engines, results[len(results)-1].scalingFactor)

	// Calculate efficiency
	for idx, r := range results {
		if idx == 0 {
			continue
		}
		efficiency := r.scalingFactor / float64(r.engines) * 100
		t.Logf("%d engines: %.1f%% efficiency", r.engines, efficiency)
	}
}

// Helpers to repeat strings (Go doesn't have built-in string repeat for formatting)
func repeatChar(ch rune, count int) string {
	b := make([]byte, count)
	for i := range b {
		b[i] = byte(ch)
	}
	return string(b)
}
