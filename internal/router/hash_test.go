package router

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/RoshanSharma11/matchloop/internal/engine"
	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

// TestHashRouter_Deterministic verifies same key always routes to same engine
func TestHashRouter_Deterministic(t *testing.T) {
	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       30 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   1000,
		EnableMetrics: false,
	}

	engines := make([]*engine.Engine, 4)
	for i := 0; i < 4; i++ {
		engines[i] = engine.New(cfg)
	}

	router := NewHashRouter(engines)

	testKeys := []string{
		"AAPL", "GOOGL", "MSFT", "AMZN", "TSLA",
		"BTC-USD", "ETH-USD", "market-1", "market-2",
	}

	// Test each key 100 times
	for _, key := range testKeys {
		firstIdx := router.RouteKey(key)
		
		for i := 0; i < 100; i++ {
			idx := router.RouteKey(key)
			if idx != firstIdx {
				t.Errorf("key %s routed inconsistently: first=%d, now=%d", key, firstIdx, idx)
			}
		}
	}
}

// TestHashRouter_Distribution verifies uniform distribution
func TestHashRouter_Distribution(t *testing.T) {
	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       30 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   1000,
		EnableMetrics: false,
	}

	numEngines := 8
	engines := make([]*engine.Engine, numEngines)
	for i := 0; i < numEngines; i++ {
		engines[i] = engine.New(cfg)
	}

	router := NewHashRouter(engines)

	// Generate 10000 different keys
	counts := make([]int, numEngines)
	numKeys := 10000

	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("key-%d", i)
		idx := router.RouteKey(key)
		counts[idx]++
	}

	// Check distribution using chi-squared test
	expected := float64(numKeys) / float64(numEngines)
	chiSquared := 0.0

	t.Logf("Distribution across %d engines for %d keys:", numEngines, numKeys)
	for i, count := range counts {
		deviation := float64(count) - expected
		chiSquared += (deviation * deviation) / expected
		percentage := float64(count) / float64(numKeys) * 100
		t.Logf("  Engine %d: %d keys (%.1f%%)", i, count, percentage)
	}

	// Chi-squared critical value for 7 degrees of freedom at 95% confidence is ~14.07
	// We use a more lenient threshold since we're not doing a formal statistical test
	if chiSquared > 20.0 {
		t.Errorf("Distribution is not uniform, chi-squared = %.2f (threshold: 20.0)", chiSquared)
	} else {
		t.Logf("Distribution is uniform, chi-squared = %.2f", chiSquared)
	}

	// Check no engine has less than 10% or more than 15% of keys
	for i, count := range counts {
		percentage := float64(count) / float64(numKeys) * 100
		if percentage < 10.0 || percentage > 15.0 {
			t.Errorf("Engine %d has %.1f%% of keys, expected ~12.5%%", i, percentage)
		}
	}
}

// TestHashRouter_EdgeCases tests edge cases
func TestHashRouter_EdgeCases(t *testing.T) {
	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       30 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   1000,
		EnableMetrics: false,
	}

	engines := make([]*engine.Engine, 4)
	for i := 0; i < 4; i++ {
		engines[i] = engine.New(cfg)
	}

	router := NewHashRouter(engines)

	tests := []struct {
		name string
		key  string
	}{
		{"empty string", ""},
		{"single char", "a"},
		{"unicode", "市场-1"},
		{"long key", string(make([]byte, 1000))},
		{"special chars", "!@#$%^&*()"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			idx := router.RouteKey(tt.key)
			if idx < 0 || idx >= router.EngineCount() {
				t.Errorf("invalid engine index: %d", idx)
			}

			// Verify deterministic
			idx2 := router.RouteKey(tt.key)
			if idx != idx2 {
				t.Errorf("non-deterministic routing for key %q", tt.key)
			}
		})
	}
}

// TestHashRouter_SingleEngine tests with single engine
func TestHashRouter_SingleEngine(t *testing.T) {
	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       30 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   1000,
		EnableMetrics: false,
	}

	engines := []*engine.Engine{engine.New(cfg)}
	router := NewHashRouter(engines)

	// All keys should route to engine 0
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("key-%d", i)
		idx := router.RouteKey(key)
		if idx != 0 {
			t.Errorf("expected engine 0, got %d", idx)
		}
	}
}

// TestHashRouter_Panic tests panic on empty engines
func TestHashRouter_Panic(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("expected panic for empty engines slice")
		}
	}()

	NewHashRouter([]*engine.Engine{})
}

// BenchmarkHashRouter_Route measures pure routing overhead
func BenchmarkHashRouter_Route(b *testing.B) {
	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       30 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   1000,
		EnableMetrics: false,
	}

	engines := make([]*engine.Engine, 8)
	for i := 0; i < 8; i++ {
		engines[i] = engine.New(cfg)
	}

	router := NewHashRouter(engines)

	intent := matchloop.Intent{
		ID:        "bench-1",
		Type:      matchloop.IntentBuy,
		Key:       "AAPL",
		Priority:  1000,
		Timestamp: time.Now(),
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = router.Route(intent)
	}
}

// BenchmarkHashRouter_RouteKey measures key-only routing
func BenchmarkHashRouter_RouteKey(b *testing.B) {
	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       30 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   1000,
		EnableMetrics: false,
	}

	engines := make([]*engine.Engine, 8)
	for i := 0; i < 8; i++ {
		engines[i] = engine.New(cfg)
	}

	router := NewHashRouter(engines)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = router.RouteKey("AAPL")
	}
}

// BenchmarkFNV1aHash measures hash function performance
func BenchmarkFNV1aHash(b *testing.B) {
	keys := []string{
		"A",
		"AAPL",
		"AAPL-USD",
		"very-long-market-identifier-key",
	}

	for _, key := range keys {
		b.Run(fmt.Sprintf("len=%d", len(key)), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(key)))

			for i := 0; i < b.N; i++ {
				_ = fnv1aHash(key)
			}
		})
	}
}

// TestFNV1aHash_Collisions checks for obvious collisions
func TestFNV1aHash_Collisions(t *testing.T) {
	numKeys := 100000
	hashes := make(map[uint64]string)
	collisions := 0

	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("key-%d", i)
		hash := fnv1aHash(key)

		if existingKey, exists := hashes[hash]; exists {
			t.Logf("Collision: %s and %s both hash to %d", key, existingKey, hash)
			collisions++
		} else {
			hashes[hash] = key
		}
	}

	collisionRate := float64(collisions) / float64(numKeys) * 100
	t.Logf("Collision rate: %.4f%% (%d collisions in %d keys)", collisionRate, collisions, numKeys)

	// With 64-bit hashes and 100K keys, collision probability is ~0.0000001%
	// Allow up to 0.01% for this test
	if collisionRate > 0.01 {
		t.Errorf("Too many collisions: %.4f%%", collisionRate)
	}
}

// TestHashRouter_EngineCount tests EngineCount method
func TestHashRouter_EngineCount(t *testing.T) {
	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       30 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   1000,
		EnableMetrics: false,
	}

	tests := []int{1, 2, 4, 8, 16}

	for _, count := range tests {
		engines := make([]*engine.Engine, count)
		for i := 0; i < count; i++ {
			engines[i] = engine.New(cfg)
		}

		router := NewHashRouter(engines)
		if router.EngineCount() != count {
			t.Errorf("expected engine count %d, got %d", count, router.EngineCount())
		}
	}
}

// TestHashRouter_VarianceAnalysis analyzes distribution variance
func TestHashRouter_VarianceAnalysis(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping variance analysis in short mode")
	}

	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       30 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   1000,
		EnableMetrics: false,
	}

	engineCounts := []int{2, 4, 8, 16}
	numKeys := 100000

	for _, numEngines := range engineCounts {
		engines := make([]*engine.Engine, numEngines)
		for i := 0; i < numEngines; i++ {
			engines[i] = engine.New(cfg)
		}

		router := NewHashRouter(engines)
		counts := make([]int, numEngines)

		for i := 0; i < numKeys; i++ {
			key := fmt.Sprintf("key-%d", i)
			idx := router.RouteKey(key)
			counts[idx]++
		}

		// Calculate statistics
		mean := float64(numKeys) / float64(numEngines)
		variance := 0.0
		minCount := numKeys
		maxCount := 0

		for _, count := range counts {
			if count < minCount {
				minCount = count
			}
			if count > maxCount {
				maxCount = count
			}
			diff := float64(count) - mean
			variance += diff * diff
		}
		variance /= float64(numEngines)
		stddev := math.Sqrt(variance)

		t.Logf("\n%d Engines, %d Keys:", numEngines, numKeys)
		t.Logf("  Mean:   %.1f", mean)
		t.Logf("  StdDev: %.1f (%.2f%%)", stddev, stddev/mean*100)
		t.Logf("  Min:    %d (%.2f%% of mean)", minCount, float64(minCount)/mean*100)
		t.Logf("  Max:    %d (%.2f%% of mean)", maxCount, float64(maxCount)/mean*100)

		// Variance should be low - we expect stddev < 2% of mean
		if stddev/mean > 0.02 {
			t.Logf("  ⚠️  High variance detected")
		}
	}
}
