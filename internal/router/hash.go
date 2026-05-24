package router

import (
	"github.com/RoshanSharma11/matchloop/internal/engine"
	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

// HashRouter implements deterministic hash-based sharding across N engines
// Uses FNV-1a hash for fast, uniform distribution with zero lock contention
type HashRouter struct {
	engines []*engine.Engine // Read-only after construction - enables lock-free routing
}

// NewHashRouter creates a new hash-based router
// Panics if engines slice is empty
func NewHashRouter(engines []*engine.Engine) *HashRouter {
	if len(engines) == 0 {
		panic("router: must provide at least one engine")
	}
	return &HashRouter{
		engines: engines,
	}
}

// Route returns the engine for the given intent using hash-based sharding
// GUARANTEES: Same key always routes to same engine (required for correctness)
// PERFORMANCE: <30ns overhead, zero allocations, no locks
func (r *HashRouter) Route(intent matchloop.Intent) *engine.Engine {
	hash := fnv1aHash(intent.Key)
	idx := hash % uint64(len(r.engines))
	return r.engines[idx]
}

// RouteKey returns the engine index for a given key (useful for testing)
func (r *HashRouter) RouteKey(key string) int {
	hash := fnv1aHash(key)
	return int(hash % uint64(len(r.engines)))
}

// EngineCount returns the number of engines in the router
func (r *HashRouter) EngineCount() int {
	return len(r.engines)
}

// fnv1aHash implements FNV-1a hash algorithm
// Fast non-cryptographic hash with good distribution properties
// Performance: ~1.5ns per byte on modern CPUs
func fnv1aHash(key string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)

	hash := uint64(offset64)
	for i := 0; i < len(key); i++ {
		hash ^= uint64(key[i])
		hash *= prime64
	}
	return hash
}
