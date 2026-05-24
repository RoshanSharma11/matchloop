package main

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/RoshanSharma11/matchloop/internal/engine"
	internalRouter "github.com/RoshanSharma11/matchloop/internal/router"
	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

// SimConfig holds all configurable simulation parameters.
type SimConfig struct {
	NumIntents       int     `json:"numIntents"`
	RatePerSec       int     `json:"ratePerSec"`
	NumSymbols       int     `json:"numSymbols"`
	NumEngines       int     `json:"numEngines"`
	BuySellRatio     float64 `json:"buySellRatio"`     // 0.0–1.0, fraction that are buys
	CancellationRate float64 `json:"cancellationRate"` // 0.0–1.0
	MaxWaitSec       float64 `json:"maxWaitSec"`
	GroupSize        int     `json:"groupSize"`
	BurstMode        bool    `json:"burstMode"`
}

func defaultSimConfig() SimConfig {
	return SimConfig{
		NumIntents:       1000,
		RatePerSec:       500,
		NumSymbols:       3,
		NumEngines:       1,
		BuySellRatio:     0.5,
		CancellationRate: 0.05,
		MaxWaitSec:       30,
		GroupSize:        2,
		BurstMode:        false,
	}
}

// MatchEvent is a serialisable match for the SSE feed.
type MatchEvent struct {
	Key       string    `json:"key"`
	IntentIDs []string  `json:"intentIds"`
	MatchedAt time.Time `json:"matchedAt"`
	LatencyUs float64   `json:"latencyUs"`
}

// matchRingBuffer holds the last cap MatchEvents.
type matchRingBuffer struct {
	mu    sync.Mutex
	items []MatchEvent
	cap   int
	head  int
	total int64 // monotonically increasing event count (atomic)
}

func newMatchRingBuffer(cap int) *matchRingBuffer {
	return &matchRingBuffer{items: make([]MatchEvent, cap), cap: cap}
}

func (r *matchRingBuffer) Push(e MatchEvent) {
	r.mu.Lock()
	r.items[r.head] = e
	r.head = (r.head + 1) % r.cap
	atomic.AddInt64(&r.total, 1)
	r.mu.Unlock()
}

// Since returns new events after lastSeen and the new total count.
func (r *matchRingBuffer) Since(lastSeen int64) ([]MatchEvent, int64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	cur := atomic.LoadInt64(&r.total)
	if cur <= lastSeen {
		return nil, cur
	}

	n := int(cur - lastSeen)
	if n > r.cap {
		n = r.cap
	}

	out := make([]MatchEvent, n)
	// head points to the next write slot; walk backwards from head
	for i := 0; i < n; i++ {
		idx := ((r.head-n+i)%r.cap + r.cap) % r.cap
		out[i] = r.items[idx]
	}
	return out, cur
}

// ShardStat holds per-engine submission count.
type ShardStat struct {
	EngineID  int   `json:"engineId"`
	Submitted int64 `json:"submitted"`
}

// MetricsPayload is sent via SSE every tick.
type MetricsPayload struct {
	Running        bool        `json:"running"`
	ElapsedSec     float64     `json:"elapsedSec"`
	ProgressPct    float64     `json:"progressPct"`
	TotalSubmitted int64       `json:"totalSubmitted"`
	TotalMatched   int64       `json:"totalMatched"`
	TotalCancelled int64       `json:"totalCancelled"`
	TotalTimedOut  int64       `json:"totalTimedOut"`
	QueueDepth     int         `json:"queueDepth"`
	IntentsPerSec  float64     `json:"intentsPerSec"`
	MatchesPerSec  float64     `json:"matchesPerSec"`
	AvgLatencyUs   float64     `json:"avgLatencyUs"`
	P50LatencyUs   float64     `json:"p50LatencyUs"`
	P95LatencyUs   float64     `json:"p95LatencyUs"`
	P99LatencyUs   float64     `json:"p99LatencyUs"`
	ShardStats     []ShardStat `json:"shardStats"`
	NumEngines     int         `json:"numEngines"`
	LatencyBuckets []int64     `json:"latencyBuckets"` // <1μs, 1-10μs, 10-100μs, 100μs-1ms, 1-10ms, >10ms
}

// Simulation manages the lifecycle of a running matchloop simulation.
type Simulation struct {
	mu      sync.Mutex
	cfg     SimConfig
	running bool

	engines []*engine.Engine
	router  *internalRouter.HashRouter

	stopCh chan struct{}

	// atomic counters (simulation-layer)
	totalSubmitted atomic.Int64
	totalMatched   atomic.Int64

	// per-shard submission counts
	shardCounts []atomic.Int64

	// latency tracking
	latencyTracker *engine.LatencyTracker

	// latency histogram buckets: <1μs, 1-10μs, 10-100μs, 100μs-1ms, 1-10ms, >10ms
	latBuckets [6]atomic.Int64

	// match ring buffer for SSE feed
	matchRing *matchRingBuffer

	startTime time.Time

	// throughput tracking (snapshot values at last tick)
	prevSubmitted int64
	prevMatched   int64
	prevTickTime  time.Time

	throughputMu  sync.Mutex
	intentsPerSec float64
	matchesPerSec float64
}

var globalSim = newSimulation()

func newSimulation() *Simulation {
	return &Simulation{
		matchRing: newMatchRingBuffer(500),
	}
}

func (s *Simulation) Start(cfg SimConfig) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.running {
		return nil
	}

	// Apply defaults/clamp
	if cfg.NumIntents < 1 {
		cfg.NumIntents = 1000
	}
	if cfg.RatePerSec < 1 {
		cfg.RatePerSec = 500
	}
	if cfg.NumSymbols < 1 {
		cfg.NumSymbols = 1
	}
	if cfg.NumSymbols > 20 {
		cfg.NumSymbols = 20
	}
	if cfg.NumEngines < 1 {
		cfg.NumEngines = 1
	}
	if cfg.NumEngines > 16 {
		cfg.NumEngines = 16
	}
	if cfg.GroupSize < 2 {
		cfg.GroupSize = 2
	}
	if cfg.MaxWaitSec <= 0 {
		cfg.MaxWaitSec = 30
	}

	s.cfg = cfg

	// Reset counters
	s.totalSubmitted.Store(0)
	s.totalMatched.Store(0)
	s.latencyTracker = engine.NewLatencyTracker(50000)
	for i := range s.latBuckets {
		s.latBuckets[i].Store(0)
	}
	s.matchRing = newMatchRingBuffer(500)
	s.stopCh = make(chan struct{})
	s.startTime = time.Now()
	s.prevSubmitted = 0
	s.prevMatched = 0
	s.prevTickTime = s.startTime
	s.intentsPerSec = 0
	s.matchesPerSec = 0

	// Build engines
	maxWait := time.Duration(float64(time.Second) * cfg.MaxWaitSec)
	engineCfg := matchloop.Config{
		GroupSize:     cfg.GroupSize,
		MaxWait:       maxWait,
		EventBuffer:   100000,
		MatchBuffer:   100000,
		EnableMetrics: true,
	}

	n := cfg.NumEngines
	s.engines = make([]*engine.Engine, n)
	s.shardCounts = make([]atomic.Int64, n)
	for i := range s.engines {
		s.engines[i] = engine.New(engineCfg)
		s.engines[i].Start()
	}

	if n > 1 {
		s.router = internalRouter.NewHashRouter(s.engines)
	} else {
		s.router = nil
	}

	s.running = true

	// One match-consumer goroutine per engine
	for _, eng := range s.engines {
		go s.consumeMatches(eng)
	}

	// Start throughput ticker
	go s.throughputTicker()

	// Start generator
	gen := newGenerator(cfg, s.engines, s.router, s.stopCh, &s.totalSubmitted, s.shardCounts)
	go gen.Run()

	return nil
}

func (s *Simulation) consumeMatches(eng *engine.Engine) {
	for {
		select {
		case m, ok := <-eng.Matches():
			if !ok {
				return
			}
			s.totalMatched.Add(1)

			// Record latency for the match (use first intent's timestamp)
			if len(m.Intents) > 0 {
				lat := m.MatchedAt.Sub(m.Intents[0].Timestamp)
				s.latencyTracker.Record(lat)
				s.recordLatencyBucket(lat)
			}

			// Build serialisable event
			ids := make([]string, len(m.Intents))
			var latUs float64
			for i, intent := range m.Intents {
				ids[i] = intent.ID
				if i == 0 {
					latUs = float64(m.MatchedAt.Sub(intent.Timestamp).Nanoseconds()) / 1e3
				}
			}
			s.matchRing.Push(MatchEvent{
				Key:       m.Key,
				IntentIDs: ids,
				MatchedAt: m.MatchedAt,
				LatencyUs: latUs,
			})

		case <-s.stopCh:
			return
		}
	}
}

func (s *Simulation) recordLatencyBucket(lat time.Duration) {
	ns := lat.Nanoseconds()
	switch {
	case ns < 1_000: // <1μs
		s.latBuckets[0].Add(1)
	case ns < 10_000: // 1–10μs
		s.latBuckets[1].Add(1)
	case ns < 100_000: // 10–100μs
		s.latBuckets[2].Add(1)
	case ns < 1_000_000: // 100μs–1ms
		s.latBuckets[3].Add(1)
	case ns < 10_000_000: // 1–10ms
		s.latBuckets[4].Add(1)
	default: // >10ms
		s.latBuckets[5].Add(1)
	}
}

func (s *Simulation) throughputTicker() {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case now := <-ticker.C:
			curSub := s.totalSubmitted.Load()
			curMat := s.totalMatched.Load()

			s.throughputMu.Lock()
			dt := now.Sub(s.prevTickTime).Seconds()
			if dt > 0 {
				s.intentsPerSec = float64(curSub-s.prevSubmitted) / dt
				s.matchesPerSec = float64(curMat-s.prevMatched) / dt
			}
			s.prevSubmitted = curSub
			s.prevMatched = curMat
			s.prevTickTime = now
			s.throughputMu.Unlock()

		case <-s.stopCh:
			return
		}
	}
}

func (s *Simulation) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.running {
		return
	}

	close(s.stopCh)
	s.running = false

	// Shutdown all engines (non-blocking; they drain in background)
	for _, eng := range s.engines {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = eng.Shutdown(ctx)
		cancel()
	}
}

func (s *Simulation) Reset() {
	s.Stop()
	s.mu.Lock()
	s.totalSubmitted.Store(0)
	s.totalMatched.Store(0)
	for i := range s.latBuckets {
		s.latBuckets[i].Store(0)
	}
	s.matchRing = newMatchRingBuffer(500)
	s.mu.Unlock()
}

// Snapshot builds a MetricsPayload from current state.
func (s *Simulation) Snapshot() MetricsPayload {
	s.mu.Lock()
	running := s.running
	cfg := s.cfg
	startTime := s.startTime
	engines := s.engines
	shardCounts := s.shardCounts
	mu := &s.throughputMu
	mu.Lock()
	ips := s.intentsPerSec
	mps := s.matchesPerSec
	mu.Unlock()
	s.mu.Unlock()

	submitted := s.totalSubmitted.Load()
	matched := s.totalMatched.Load()

	// Aggregate from per-engine metrics
	var queueDepth int
	var totalCancelled, totalTimedOut uint64
	for _, eng := range engines {
		m := eng.GetMetrics()
		queueDepth += m.CurrentQueueDepth
		totalCancelled += m.IntentsCancelled
		totalTimedOut += m.IntentsTimedOut
	}

	// Latency stats
	var avgUs, p50, p95, p99 float64
	if s.latencyTracker != nil {
		stats := s.latencyTracker.Calculate()
		avgUs = float64(stats.Mean.Nanoseconds()) / 1e3
		p50 = float64(stats.P50.Nanoseconds()) / 1e3
		p95 = float64(stats.P95.Nanoseconds()) / 1e3
		p99 = float64(stats.P99.Nanoseconds()) / 1e3
	}

	// Latency buckets
	buckets := make([]int64, 6)
	for i := range buckets {
		buckets[i] = s.latBuckets[i].Load()
	}

	// Shard stats
	shards := make([]ShardStat, len(shardCounts))
	for i := range shardCounts {
		shards[i] = ShardStat{EngineID: i, Submitted: shardCounts[i].Load()}
	}

	var elapsed, progress float64
	if running || !startTime.IsZero() {
		elapsed = time.Since(startTime).Seconds()
	}
	if cfg.NumIntents > 0 {
		progress = float64(submitted) / float64(cfg.NumIntents) * 100
		if progress > 100 {
			progress = 100
		}
	}

	return MetricsPayload{
		Running:        running,
		ElapsedSec:     elapsed,
		ProgressPct:    progress,
		TotalSubmitted: submitted,
		TotalMatched:   matched,
		TotalCancelled: int64(totalCancelled),
		TotalTimedOut:  int64(totalTimedOut),
		QueueDepth:     queueDepth,
		IntentsPerSec:  ips,
		MatchesPerSec:  mps,
		AvgLatencyUs:   avgUs,
		P50LatencyUs:   p50,
		P95LatencyUs:   p95,
		P99LatencyUs:   p99,
		ShardStats:     shards,
		NumEngines:     len(engines),
		LatencyBuckets: buckets,
	}
}
