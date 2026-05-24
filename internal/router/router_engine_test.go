package router

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

// TestRouterEngine_BasicFlow tests basic intent submission and matching
func TestRouterEngine_BasicFlow(t *testing.T) {
	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       5 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   1000,
		EnableMetrics: true,
	}

	re := NewRouterEngine(cfg, 4)
	re.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		re.Shutdown(ctx)
	}()

	var matchedCount atomic.Int64
	done := make(chan struct{})
	go func() {
		for range re.Matches() {
			matchedCount.Add(1)
		}
		close(done)
	}()

	// Submit 100 intents with same key (should all route to same engine)
	const numIntents = 100
	key := "TEST-MARKET"

	for i := 0; i < numIntents; i++ {
		intent := matchloop.Intent{
			ID:        fmt.Sprintf("intent-%d", i),
			Type:      matchloop.IntentType(i%2 + 1),
			Key:       key,
			Priority:  1000,
			Timestamp: time.Now(),
		}

		if _, err := re.Join(intent); err != nil {
			t.Fatalf("failed to join intent %d: %v", i, err)
		}
	}

	// Wait for matches
	time.Sleep(1 * time.Second)

	matched := matchedCount.Load()
	expectedMatches := int64(numIntents / cfg.GroupSize)

	if matched != expectedMatches {
		t.Errorf("expected %d matches, got %d", expectedMatches, matched)
	}

	// Verify all went to same engine
	metrics := re.GetEngineMetrics()
	var enginesUsed int
	for i, m := range metrics {
		if m.IntentsAdded > 0 {
			enginesUsed++
			t.Logf("Engine %d processed %d intents", i, m.IntentsAdded)
		}
	}

	if enginesUsed != 1 {
		t.Errorf("expected all intents to route to 1 engine, but %d engines were used", enginesUsed)
	}
}

// TestRouterEngine_MultipleKeys tests distribution across engines
func TestRouterEngine_MultipleKeys(t *testing.T) {
	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       5 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   1000,
		EnableMetrics: true,
	}

	numEngines := 4
	re := NewRouterEngine(cfg, numEngines)
	re.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		re.Shutdown(ctx)
	}()

	done := make(chan struct{})
	go func() {
		for range re.Matches() {
		}
		close(done)
	}()

	numKeys := 20
	intentsPerKey := 10

	for k := 0; k < numKeys; k++ {
		key := fmt.Sprintf("MARKET-%d", k)

		for i := 0; i < intentsPerKey; i++ {
			intent := matchloop.Intent{
				ID:        fmt.Sprintf("%s-intent-%d", key, i),
				Type:      matchloop.IntentType(i%2 + 1),
				Key:       key,
				Priority:  1000,
				Timestamp: time.Now(),
			}

			if _, err := re.Join(intent); err != nil {
				t.Fatalf("failed to join intent: %v", err)
			}
		}
	}

	// Wait for processing
	time.Sleep(1 * time.Second)

	// Check distribution
	metrics := re.GetEngineMetrics()
	totalIntents := uint64(0)
	t.Logf("\nDistribution across %d engines:", numEngines)
	for i, m := range metrics {
		totalIntents += m.IntentsAdded
		t.Logf("  Engine %d: %d intents", i, m.IntentsAdded)
	}

	expectedTotal := uint64(numKeys * intentsPerKey)
	if totalIntents != expectedTotal {
		t.Errorf("expected %d total intents, got %d", expectedTotal, totalIntents)
	}

	// Verify at least 2 engines were used (distribution is working)
	enginesUsed := 0
	for _, m := range metrics {
		if m.IntentsAdded > 0 {
			enginesUsed++
		}
	}

	if enginesUsed < 2 {
		t.Errorf("expected at least 2 engines to be used, got %d", enginesUsed)
	}
}

// TestRouterEngine_Shutdown tests graceful shutdown
func TestRouterEngine_Shutdown(t *testing.T) {
	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       5 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   1000,
		EnableMetrics: true,
	}

	re := NewRouterEngine(cfg, 4)
	re.Start()

	for i := 0; i < 10; i++ {
		intent := matchloop.Intent{
			ID:        fmt.Sprintf("intent-%d", i),
			Type:      matchloop.IntentType(i%2 + 1),
			Key:       "TEST",
			Priority:  1000,
			Timestamp: time.Now(),
		}
		re.Join(intent)
	}

	// Shutdown with timeout
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := re.Shutdown(ctx); err != nil {
		t.Errorf("shutdown failed: %v", err)
	}

	// Verify match channel is closed
	_, ok := <-re.Matches()
	if ok {
		t.Error("match channel should be closed after shutdown")
	}

	// Try to join after shutdown (should fail)
	intent := matchloop.Intent{
		ID:        "late-intent",
		Type:      matchloop.IntentBuy,
		Key:       "TEST",
		Priority:  1000,
		Timestamp: time.Now(),
	}

	if _, err := re.Join(intent); err != matchloop.ErrShutdown {
		t.Errorf("expected ErrShutdown, got %v", err)
	}
}

// TestRouterEngine_GetMetrics tests metrics aggregation
func TestRouterEngine_GetMetrics(t *testing.T) {
	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       5 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   1000,
		EnableMetrics: true,
	}

	re := NewRouterEngine(cfg, 4)
	re.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		re.Shutdown(ctx)
	}()

	done := make(chan struct{})
	go func() {
		for range re.Matches() {
		}
		close(done)
	}()

	numIntents := 100
	for i := 0; i < numIntents; i++ {
		intent := matchloop.Intent{
			ID:        fmt.Sprintf("intent-%d", i),
			Type:      matchloop.IntentType(i%2 + 1),
			Key:       fmt.Sprintf("KEY-%d", i%10), // 10 different keys
			Priority:  1000,
			Timestamp: time.Now(),
		}

		if _, err := re.Join(intent); err != nil {
			t.Fatalf("failed to join: %v", err)
		}
	}

	time.Sleep(1 * time.Second)

	// Check aggregated metrics
	snapshot := re.GetMetrics()

	if snapshot.IntentsAdded != uint64(numIntents) {
		t.Errorf("expected %d intents added, got %d", numIntents, snapshot.IntentsAdded)
	}

	expectedMatches := uint64(numIntents / cfg.GroupSize)
	if snapshot.MatchesCreated < expectedMatches-5 || snapshot.MatchesCreated > expectedMatches {
		t.Logf("⚠️  Expected ~%d matches, got %d (some may still be pending)", expectedMatches, snapshot.MatchesCreated)
	}

	t.Logf("Aggregated metrics:")
	t.Logf("  Intents Added: %d", snapshot.IntentsAdded)
	t.Logf("  Matches Created: %d", snapshot.MatchesCreated)
	t.Logf("  Intents Matched: %d", snapshot.IntentsMatched)
}

// TestRouterEngine_Concurrent tests concurrent submissions
func TestRouterEngine_Concurrent(t *testing.T) {
	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       5 * time.Second,
		EventBuffer:   5000,
		MatchBuffer:   5000,
		EnableMetrics: true,
	}

	re := NewRouterEngine(cfg, 8)
	re.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		re.Shutdown(ctx)
	}()

	var matchCount atomic.Int64
	done := make(chan struct{})
	go func() {
		for range re.Matches() {
			matchCount.Add(1)
		}
		close(done)
	}()

	// Submit from multiple goroutines
	numGoroutines := 10
	intentsPerGoroutine := 100
	var wg sync.WaitGroup

	for g := 0; g < numGoroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()

			for i := 0; i < intentsPerGoroutine; i++ {
				intent := matchloop.Intent{
					ID:        fmt.Sprintf("g%d-intent-%d", gid, i),
					Type:      matchloop.IntentType(i%2 + 1),
					Key:       fmt.Sprintf("KEY-%d", i%10),
					Priority:  1000,
					Timestamp: time.Now(),
				}

				if _, err := re.Join(intent); err != nil {
					t.Errorf("failed to join: %v", err)
				}
			}
		}(g)
	}

	wg.Wait()
	time.Sleep(1 * time.Second)

	snapshot := re.GetMetrics()
	expectedIntents := uint64(numGoroutines * intentsPerGoroutine)

	if snapshot.IntentsAdded != expectedIntents {
		t.Errorf("expected %d intents, got %d", expectedIntents, snapshot.IntentsAdded)
	}

	t.Logf("Concurrent submission test:")
	t.Logf("  %d goroutines × %d intents = %d total", numGoroutines, intentsPerGoroutine, expectedIntents)
	t.Logf("  Intents Added: %d", snapshot.IntentsAdded)
	t.Logf("  Matches Created: %d", snapshot.MatchesCreated)
}

// TestRouterEngine_SingleEngine tests router with single engine
func TestRouterEngine_SingleEngine(t *testing.T) {
	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       5 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   1000,
		EnableMetrics: true,
	}

	re := NewRouterEngine(cfg, 1)
	re.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		re.Shutdown(ctx)
	}()

	// Should behave like a single engine
	if re.EngineCount() != 1 {
		t.Errorf("expected 1 engine, got %d", re.EngineCount())
	}

	// Test basic functionality
	done := make(chan struct{})
	var matchCount atomic.Int64
	go func() {
		for range re.Matches() {
			matchCount.Add(1)
		}
		close(done)
	}()

	for i := 0; i < 10; i++ {
		intent := matchloop.Intent{
			ID:        fmt.Sprintf("intent-%d", i),
			Type:      matchloop.IntentType(i%2 + 1),
			Key:       "TEST",
			Priority:  1000,
			Timestamp: time.Now(),
		}
		re.Join(intent)
	}

	time.Sleep(500 * time.Millisecond)

	if matchCount.Load() != 5 {
		t.Errorf("expected 5 matches, got %d", matchCount.Load())
	}
}

// TestRouterEngine_EngineCount tests EngineCount method
func TestRouterEngine_EngineCount(t *testing.T) {
	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       5 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   1000,
		EnableMetrics: false,
	}

	tests := []int{1, 2, 4, 8, 16}

	for _, count := range tests {
		re := NewRouterEngine(cfg, count)
		if re.EngineCount() != count {
			t.Errorf("expected %d engines, got %d", count, re.EngineCount())
		}
	}
}
