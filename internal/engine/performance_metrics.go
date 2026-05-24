package engine

import (
	"sort"
	"sync"
	"time"
)

// LatencyTracker tracks latency measurements with percentile calculations
type LatencyTracker struct {
	mu       sync.Mutex
	samples  []time.Duration
	capacity int
}

// NewLatencyTracker creates a new latency tracker with given capacity
func NewLatencyTracker(capacity int) *LatencyTracker {
	return &LatencyTracker{
		samples:  make([]time.Duration, 0, capacity),
		capacity: capacity,
	}
}

// Record adds a latency sample
func (lt *LatencyTracker) Record(latency time.Duration) {
	lt.mu.Lock()
	defer lt.mu.Unlock()
	
	if len(lt.samples) < lt.capacity {
		lt.samples = append(lt.samples, latency)
	}
}

// LatencyStats represents latency statistics
type LatencyStats struct {
	Count   int
	Min     time.Duration
	Max     time.Duration
	Mean    time.Duration
	P50     time.Duration
	P95     time.Duration
	P99     time.Duration
	P999    time.Duration
	Samples []time.Duration
}

// Calculate computes latency statistics
func (lt *LatencyTracker) Calculate() LatencyStats {
	lt.mu.Lock()
	defer lt.mu.Unlock()
	
	if len(lt.samples) == 0 {
		return LatencyStats{}
	}
	
	// Make a copy and sort
	sorted := make([]time.Duration, len(lt.samples))
	copy(sorted, lt.samples)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i] < sorted[j]
	})
	
	// Calculate stats
	var sum time.Duration
	for _, d := range sorted {
		sum += d
	}
	
	stats := LatencyStats{
		Count:   len(sorted),
		Min:     sorted[0],
		Max:     sorted[len(sorted)-1],
		Mean:    sum / time.Duration(len(sorted)),
		Samples: sorted,
	}
	
	// Calculate percentiles
	stats.P50 = percentile(sorted, 0.50)
	stats.P95 = percentile(sorted, 0.95)
	stats.P99 = percentile(sorted, 0.99)
	stats.P999 = percentile(sorted, 0.999)
	
	return stats
}

// Reset clears all samples
func (lt *LatencyTracker) Reset() {
	lt.mu.Lock()
	defer lt.mu.Unlock()
	lt.samples = lt.samples[:0]
}

// percentile calculates the percentile from sorted samples
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	
	idx := int(float64(len(sorted)) * p)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	
	return sorted[idx]
}

// ThroughputTracker tracks throughput over time windows
type ThroughputTracker struct {
	mu        sync.Mutex
	count     int64
	startTime time.Time
	windows   []ThroughputWindow
}

// ThroughputWindow represents throughput in a time window
type ThroughputWindow struct {
	Start      time.Time
	End        time.Time
	Count      int64
	Rate       float64
	DurationMs int64
}

// NewThroughputTracker creates a new throughput tracker
func NewThroughputTracker() *ThroughputTracker {
	return &ThroughputTracker{
		startTime: time.Now(),
		windows:   make([]ThroughputWindow, 0, 100),
	}
}

// Record increments the counter
func (tt *ThroughputTracker) Record(n int64) {
	tt.mu.Lock()
	defer tt.mu.Unlock()
	tt.count += n
}

// Snapshot captures current throughput
func (tt *ThroughputTracker) Snapshot() ThroughputWindow {
	tt.mu.Lock()
	defer tt.mu.Unlock()
	
	now := time.Now()
	duration := now.Sub(tt.startTime)
	
	window := ThroughputWindow{
		Start:      tt.startTime,
		End:        now,
		Count:      tt.count,
		Rate:       float64(tt.count) / duration.Seconds(),
		DurationMs: duration.Milliseconds(),
	}
	
	tt.windows = append(tt.windows, window)
	
	// Reset for next window
	tt.startTime = now
	tt.count = 0
	
	return window
}

// PerBookMetrics tracks per-book performance
type PerBookMetrics struct {
	mu      sync.RWMutex
	metrics map[string]*BookMetric
}

// BookMetric represents metrics for a single book
type BookMetric struct {
	Key              string
	IntentsSubmitted int64
	IntentsMatched   int64
	MatchLatency     *LatencyTracker
	QueueDepth       int64
	LastUpdateTime   time.Time
}

// NewPerBookMetrics creates per-book metrics tracker
func NewPerBookMetrics() *PerBookMetrics {
	return &PerBookMetrics{
		metrics: make(map[string]*BookMetric),
	}
}

// RecordSubmission records an intent submission for a book
func (pbm *PerBookMetrics) RecordSubmission(key string) {
	pbm.mu.Lock()
	defer pbm.mu.Unlock()
	
	metric, exists := pbm.metrics[key]
	if !exists {
		metric = &BookMetric{
			Key:          key,
			MatchLatency: NewLatencyTracker(10000),
		}
		pbm.metrics[key] = metric
	}
	
	metric.IntentsSubmitted++
	metric.LastUpdateTime = time.Now()
}

// RecordMatch records a match for a book
func (pbm *PerBookMetrics) RecordMatch(key string, latency time.Duration) {
	pbm.mu.Lock()
	defer pbm.mu.Unlock()
	
	metric, exists := pbm.metrics[key]
	if !exists {
		return
	}
	
	metric.IntentsMatched++
	metric.MatchLatency.Record(latency)
	metric.LastUpdateTime = time.Now()
}

// UpdateQueueDepth updates queue depth for a book
func (pbm *PerBookMetrics) UpdateQueueDepth(key string, depth int64) {
	pbm.mu.Lock()
	defer pbm.mu.Unlock()
	
	metric, exists := pbm.metrics[key]
	if !exists {
		return
	}
	
	metric.QueueDepth = depth
}

// GetBook returns metrics for a specific book
func (pbm *PerBookMetrics) GetBook(key string) *BookMetric {
	pbm.mu.RLock()
	defer pbm.mu.RUnlock()
	return pbm.metrics[key]
}

// GetAllBooks returns metrics for all books
func (pbm *PerBookMetrics) GetAllBooks() map[string]*BookMetric {
	pbm.mu.RLock()
	defer pbm.mu.RUnlock()
	
	result := make(map[string]*BookMetric, len(pbm.metrics))
	for k, v := range pbm.metrics {
		result[k] = v
	}
	return result
}

// Reset clears all book metrics
func (pbm *PerBookMetrics) Reset() {
	pbm.mu.Lock()
	defer pbm.mu.Unlock()
	pbm.metrics = make(map[string]*BookMetric)
}
