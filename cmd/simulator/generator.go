package main

import (
	"fmt"
	"math/rand"
	"sync/atomic"
	"time"

	"github.com/RoshanSharma11/matchloop/internal/engine"
	internalRouter "github.com/RoshanSharma11/matchloop/internal/router"
	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

var symbolPool = []string{
	"BTC-USD", "ETH-USD", "SOL-USD", "BNB-USD", "AVAX-USD",
	"DOT-USD", "LINK-USD", "UNI-USD", "MATIC-USD", "ADA-USD",
	"ATOM-USD", "FTM-USD", "NEAR-USD", "APT-USD", "ARB-USD",
	"OP-USD", "DOGE-USD", "XRP-USD", "LTC-USD", "BCH-USD",
}

// generator submits intents to the engine(s) according to SimConfig.
type generator struct {
	cfg         SimConfig
	engines     []*engine.Engine
	router      *internalRouter.HashRouter
	stopCh      <-chan struct{}
	submitted   *atomic.Int64
	shardCounts []atomic.Int64
	symbols     []string
	rng         *rand.Rand
}

func newGenerator(
	cfg SimConfig,
	engines []*engine.Engine,
	router *internalRouter.HashRouter,
	stopCh <-chan struct{},
	submitted *atomic.Int64,
	shardCounts []atomic.Int64,
) *generator {
	n := cfg.NumSymbols
	if n > len(symbolPool) {
		n = len(symbolPool)
	}
	syms := make([]string, n)
	copy(syms, symbolPool[:n])

	return &generator{
		cfg:         cfg,
		engines:     engines,
		router:      router,
		stopCh:      stopCh,
		submitted:   submitted,
		shardCounts: shardCounts,
		symbols:     syms,
		rng:         rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (g *generator) Run() {
	total := g.cfg.NumIntents
	submitted := 0

	if g.cfg.BurstMode {
		// Submit everything as fast as possible
		for submitted < total {
			select {
			case <-g.stopCh:
				return
			default:
				// Submit a batch of 500 per iteration to avoid spinning too hot
				batchSize := 500
				if submitted+batchSize > total {
					batchSize = total - submitted
				}
				for i := 0; i < batchSize; i++ {
					g.submitOne()
				}
				submitted += batchSize
			}
		}
		return
	}

	// Steady-rate mode: tick every 10ms and submit (ratePerSec / 100) intents per tick.
	// This is more efficient than a per-intent ticker.
	tickInterval := 10 * time.Millisecond
	intentsPerTick := g.cfg.RatePerSec / 100
	if intentsPerTick < 1 {
		intentsPerTick = 1
	}

	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()

	for submitted < total {
		select {
		case <-g.stopCh:
			return
		case <-ticker.C:
			batch := intentsPerTick
			if submitted+batch > total {
				batch = total - submitted
			}
			for i := 0; i < batch; i++ {
				g.submitOne()
			}
			submitted += batch
		}
	}
}

func (g *generator) submitOne() {
	intent := g.randomIntent()

	// Route to the right engine
	var eng *engine.Engine
	var shardIdx int
	if g.router != nil {
		shardIdx = g.router.RouteKey(intent.Key)
		eng = g.engines[shardIdx]
	} else {
		eng = g.engines[0]
		shardIdx = 0
	}

	ticket, err := eng.Join(intent)
	if err != nil {
		// Engine full or shutting down — skip
		return
	}

	g.submitted.Add(1)
	g.shardCounts[shardIdx].Add(1)

	// Randomly cancel based on cancellation rate
	if g.cfg.CancellationRate > 0 && g.rng.Float64() < g.cfg.CancellationRate {
		go func() {
			// Small random delay before cancelling to simulate real-world cancel flow
			delay := time.Duration(g.rng.Intn(50)+10) * time.Millisecond
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-timer.C:
				ticket.Cancel()
			case <-ticket.Done():
			case <-g.stopCh:
			}
		}()
	}
}

func (g *generator) randomIntent() matchloop.Intent {
	sym := g.symbols[g.rng.Intn(len(g.symbols))]

	var intentType matchloop.IntentType
	if g.rng.Float64() < g.cfg.BuySellRatio {
		intentType = matchloop.IntentBuy
	} else {
		intentType = matchloop.IntentSell
	}

	priority := g.rng.Intn(100) + 1

	price := 100.0 + g.rng.Float64()*99900.0
	qty := 0.001 + g.rng.Float64()*9.999
	userID := fmt.Sprintf("user-%06d", g.rng.Intn(100000))

	return matchloop.Intent{
		ID:        fmt.Sprintf("%s-%d-%d", sym, time.Now().UnixNano(), g.rng.Int63()),
		Type:      intentType,
		Key:       sym,
		Priority:  priority,
		Timestamp: time.Now(),
		Metadata: map[string]interface{}{
			"price":    price,
			"quantity": qty,
			"userID":   userID,
		},
	}
}
