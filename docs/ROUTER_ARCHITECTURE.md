# Multi-Engine Router Architecture

## Executive Summary

This document outlines the architecture for a high-performance router that distributes traffic across N matching engines. The design prioritizes **low latency** (<100ns routing overhead), **high throughput** (10M+ ops/sec), and **horizontal scalability** while maintaining correctness guarantees.

## Current State (Single Engine)

### Performance Characteristics
- **800K+ intents/sec** submission rate
- **Sub-microsecond** matching latency
- Lock-free event loop (single-owner design)
- Zero-copy hot paths

### Bottleneck Analysis
Single engine is bottlenecked by:
1. **Sequential processing**: One goroutine handles all events
2. **Bounded channel capacity**: EventBuffer limits burst handling
3. **CPU affinity**: Cannot utilize multiple cores effectively

## Design Goals

### Primary Objectives
1. **Linear Scalability**: N engines → N× throughput
2. **Minimal Routing Overhead**: <100ns per routing decision
3. **Load Balance**: Even distribution across engines
4. **Correctness**: Same-key intents MUST route to same engine
5. **No Lock Contention**: Zero shared mutable state

### Performance Targets
- **Router Throughput**: 10M+ routing decisions/sec
- **Router Latency**: <100ns per routing (P99)
- **Aggregate Throughput**: N × 800K intents/sec (where N = engine count)
- **Memory Overhead**: <1MB per engine

## Architecture Options Analysis

### Option 1: Hash-Based Sharding (RECOMMENDED)

#### Design
```
                     ┌──────────────┐
                     │   Router     │
                     │  (Stateless) │
                     └──────┬───────┘
                            │
              Hash(Intent.Key) % N
                            │
         ┌──────────────────┼──────────────────┐
         ▼                  ▼                  ▼
    ┌─────────┐        ┌─────────┐       ┌─────────┐
    │Engine 0 │        │Engine 1 │  ...  │Engine N │
    │ Key="A" │        │ Key="B" │       │ Key="Z" │
    └─────────┘        └─────────┘       └─────────┘
```

#### Routing Algorithm
```go
func Route(intent Intent, engines []Engine) Engine {
    hash := fnv1a.Hash(intent.Key)
    index := hash % len(engines)
    return engines[index]
}
```

#### Advantages
✅ **O(1) routing** - Constant time lookup  
✅ **Deterministic** - Same key → Same engine (correctness)  
✅ **Zero locks** - No shared state  
✅ **CPU cache friendly** - Engine slice is read-only  
✅ **Simple implementation** - ~50 LOC  
✅ **Predictable load** - Uniform distribution with good hash

#### Disadvantages
❌ **Rebalancing complexity** - Adding/removing engines requires rehashing  
❌ **Hot key skew** - One popular key can overload single engine  
❌ **Fixed partitioning** - Cannot dynamically rebalance

#### Performance Characteristics
- **Routing Time**: 10-30ns (hash computation)
- **Memory**: O(1) - just engine slice
- **Lock Contention**: None
- **Cache Efficiency**: Excellent (read-only data)

---

### Option 2: Consistent Hashing

#### Design
```
    Hash Ring: 0 → 2^32
    ┌────────────────────────────┐
    │   V0   V1   V2  ...  VN   │  (Virtual nodes)
    └────────────────────────────┘
         ↓    ↓    ↓        ↓
       Eng0 Eng1 Eng0 ... EngN
```

#### Advantages
✅ **Graceful rebalancing** - Adding engine only affects 1/N keys  
✅ **Minimal reshuffling** - ~K/N keys move when scaling  
✅ **Virtual nodes** - Better load distribution

#### Disadvantages
❌ **Binary search overhead** - O(log V) where V = virtual nodes  
❌ **Complex implementation** - ~300 LOC  
❌ **Memory overhead** - Requires sorted ring structure  
❌ **Still vulnerable to hot keys**

#### Performance Characteristics
- **Routing Time**: 50-100ns (binary search)
- **Memory**: O(N × V) - virtual node ring
- **Added Complexity**: High

---

### Option 3: Round-Robin with Key Affinity

#### Design
```
Router maintains:
  - keyToEngine map[string]int
  - nextEngine atomic.Int32
  - mutex for map access
```

#### Advantages
✅ **Perfect load balance** - Distributes new keys evenly  
✅ **Key affinity** - Remembers previous routing

#### Disadvantages
❌ **Lock contention** - Map requires mutex/sync.Map  
❌ **Memory growth** - Map grows unbounded  
❌ **Cache pollution** - Map lookups are cache-unfriendly  
❌ **No deterministic routing** - First-seen determines routing

#### Performance Characteristics
- **Routing Time**: 100-500ns (map lookup + lock)
- **Memory**: O(K) where K = unique keys (unbounded)
- **Lock Contention**: HIGH - critical path bottleneck

---

### Option 4: Work-Stealing Queue Pool

#### Design
```
Each engine has a lock-free queue
Router tries engines round-robin until one accepts
```

#### Advantages
✅ **Dynamic load balancing** - Auto-adjusts to engine speed  
✅ **No hot key problem** - Work spreads naturally

#### Disadvantages
❌ **Breaks correctness** - Same key can go to different engines  
❌ **Contention on queue access** - CAS operations scale poorly  
❌ **Retry overhead** - May try multiple engines per intent

#### Performance Characteristics
- **Routing Time**: 200-1000ns (CAS retries)
- **Correctness**: ❌ VIOLATED - Same key may match incorrectly

---

## Recommended Architecture: Hash-Based Sharding

### Why This Design?

1. **Correctness First**: Guarantees same-key routing (required for matching)
2. **Performance**: 10-30ns routing overhead is negligible vs 800K/sec engine throughput
3. **Simplicity**: Easy to implement, test, and reason about
4. **Scalability**: Linear scaling without coordination overhead
5. **Production Proven**: Used by Redis Cluster, Kafka, Cassandra

### Hash Function Selection

**Choice: FNV-1a**
```go
func fnv1aHash(key string) uint64 {
    const prime = 0x100000001b3
    hash := uint64(14695981039346656037)
    for i := 0; i < len(key); i++ {
        hash ^= uint64(key[i])
        hash *= prime
    }
    return hash
}
```

**Why FNV-1a?**
- ✅ **Fast**: ~1.5ns per byte (faster than SHA, MD5)
- ✅ **Good distribution**: Low collision rate for short strings
- ✅ **Simple**: No dependencies, inline-able
- ✅ **Non-cryptographic**: Don't need security, just distribution

**Alternatives Considered:**
- ❌ CRC32: Slower, hardware-dependent
- ❌ xxHash: Overkill for small keys
- ❌ Modulo: Terrible distribution

---

## Implementation Design

### Router Interface

```go
package router

type Router interface {
    // Route returns the engine for the given intent
    // MUST be thread-safe and lock-free
    Route(intent Intent) Engine
    
    // RouteKey returns engine index for a key (for testing)
    RouteKey(key string) int
    
    // Engines returns number of engines
    EngineCount() int
}
```

### Core Implementation

```go
type HashRouter struct {
    engines []Engine  // Read-only after construction
}

func NewHashRouter(engines []Engine) *HashRouter {
    if len(engines) == 0 {
        panic("must provide at least one engine")
    }
    return &HashRouter{engines: engines}
}

func (r *HashRouter) Route(intent Intent) Engine {
    hash := fnv1aHash(intent.Key)
    idx := hash % uint64(len(r.engines))
    return r.engines[idx]
}
```

**Critical Properties:**
- ✅ No locks (engines slice is read-only)
- ✅ No allocations (operates on value types)
- ✅ No shared mutable state
- ✅ Inlinable (compiler can optimize)

---

## Multi-Engine Orchestration

### RouterEngine Wrapper

```go
type RouterEngine struct {
    router   *HashRouter
    engines  []*Engine
    
    // Aggregated match channel
    matchCh  chan Match
    
    // Shutdown coordination
    shutdownCh chan struct{}
    doneCh     chan struct{}
}

func NewRouterEngine(cfg Config, numEngines int) *RouterEngine {
    engines := make([]*Engine, numEngines)
    for i := 0; i < numEngines; i++ {
        engines[i] = New(cfg)
    }
    
    re := &RouterEngine{
        router:     NewHashRouter(engines),
        engines:    engines,
        matchCh:    make(chan Match, cfg.MatchBuffer * numEngines),
        shutdownCh: make(chan struct{}),
        doneCh:     make(chan struct{}),
    }
    
    return re
}
```

### Match Aggregation Strategy

**Option A: Fan-In Goroutine (SIMPLE)**
```go
// One goroutine merges all match channels
for _, eng := range re.engines {
    go func(e *Engine) {
        for match := range e.Matches() {
            re.matchCh <- match  // May block if consumer is slow
        }
    }(eng)
}
```

**Option B: Select-Based Multiplexing (COMPLEX)**
```go
// Select across all engine channels
cases := make([]reflect.SelectCase, len(re.engines))
for i, eng := range re.engines {
    cases[i] = reflect.SelectCase{
        Dir: reflect.SelectRecv,
        Chan: reflect.ValueOf(eng.Matches()),
    }
}
```

**Recommendation**: Option A (Fan-In)
- Simpler code (10 LOC vs 50 LOC)
- Better performance (no reflection)
- Goroutines are cheap (~2KB stack)
- Clear failure semantics

---

## Performance Predictions

### Theoretical Maximum Throughput

**Single Engine**: 800K intents/sec

**N Engines with Routing**:
```
Routing overhead: 30ns
Engine processing: 1250ns (1/800K)
Total per-intent: 1280ns

Max throughput = N × (1/1280ns) = N × 781K/sec
```

**Expected Scaling**:
| Engines | Theoretical | Expected | Efficiency |
|---------|-------------|----------|------------|
| 1       | 800K/s      | 800K/s   | 100%       |
| 2       | 1562K/s     | 1500K/s  | 96%        |
| 4       | 3124K/s     | 2900K/s  | 93%        |
| 8       | 6248K/s     | 5600K/s  | 90%        |
| 16      | 12496K/s    | 10800K/s | 86%        |

**Efficiency loss factors**:
- Context switching overhead (~2%)
- NUMA effects on multi-socket systems (~3%)
- Channel contention on match aggregation (~5%)

---

## Hot Key Mitigation

### Problem
If one key has 80% of traffic, that engine becomes bottleneck.

### Solutions

**Phase 1** (Initial): Accept limitation
- Document hot key risk
- Recommend application-level sharding

**Phase 2** (Future): Key Range Splitting
```go
// Split hot keys across multiple engines
if isHotKey(key) {
    subkey := key + ":" + hash(metadata) % 4
    return route(subkey)
}
```

**Phase 3** (Future): Dynamic Rebalancing
- Detect hot keys via metrics
- Dynamically assign hot keys to multiple engines
- Requires complex coordination (out of scope for v1)

---

## Testing Strategy

### Unit Tests
1. **Deterministic routing**: Same key → Same engine
2. **Uniform distribution**: Chi-squared test on hash distribution
3. **Thread safety**: Concurrent routing from N goroutines
4. **Edge cases**: Empty keys, long keys, Unicode

### Benchmark Tests
1. **Routing overhead**: Measure pure routing time
2. **Scalability**: 1, 2, 4, 8, 16 engines
3. **Contention**: M goroutines → N engines where M >> N
4. **Hot key**: 80% traffic to one key

### Integration Tests
1. **Correctness**: Verify matches only occur within same key
2. **Shutdown**: Graceful shutdown of all engines
3. **Backpressure**: Behavior when engines are slow

---

## Memory Analysis

### Per-Router Overhead
```
Router struct:
  - engines slice: 24 bytes (header)
  - engine pointers: 8 × N bytes
Total: 24 + 8N bytes

For N=16: 152 bytes
```

### Per-Engine Overhead
```
Engine struct: ~200 bytes
Channels: EventBuffer + MatchBuffer elements
  - EventBuffer=10K → ~320KB per engine
  - MatchBuffer=10K → ~320KB per engine
  
Total per engine: ~640KB
Total for N engines: ~640KB × N
```

**Example**: 16 engines = ~10MB memory overhead
- **Verdict**: Negligible for server applications

---

## Failure Modes & Handling

### Engine Crash
**Problem**: One engine panics
**Solution**: Recover in engine event loop, emit error metric
```go
defer func() {
    if r := recover(); r != nil {
        log.Error("engine panic", "engine", id, "error", r)
        e.metrics.RecordPanic()
    }
}()
```

### Engine Slowdown
**Problem**: One engine is slow (GC pause, CPU throttling)
**Detection**: Monitor per-engine queue depth
**Mitigation**: Alert, but don't reroute (breaks correctness)

### Match Channel Full
**Problem**: Consumer can't keep up with match production
**Current**: Drop matches, increment MatchesDropped metric
**Future**: Backpressure signal to router

---

## Metrics & Observability

### Per-Engine Metrics
- Intents routed
- Queue depth (event queue)
- Match rate
- Latency percentiles

### Router-Level Metrics
- Routing decisions/sec
- Key distribution (top-k keys)
- Hot key detection (>10% threshold)
- Per-engine load balance ratio

### Dashboards
1. **Throughput**: Aggregate intents/sec across engines
2. **Latency**: P50/P99/P999 heatmap per engine
3. **Load Balance**: Bar chart of intents per engine
4. **Hot Keys**: Top 10 keys by volume

---

## Migration Path

### Phase 1: Implementation (This PR)
✅ Implement HashRouter with FNV-1a
✅ Implement RouterEngine wrapper
✅ Unit tests for correctness
✅ Benchmark tests for scaling

### Phase 2: Production Validation
- Deploy in staging with real traffic patterns
- Validate latency remains <10ms P99
- Validate linear scaling 1→4→8 engines
- Collect metrics on key distribution

### Phase 3: Optimizations (Future)
- Hot key detection & splitting
- Consistent hashing for dynamic scaling
- NUMA-aware engine placement
- Custom allocator for zero-copy channels

---

## Security Considerations

### DoS Attacks

**Hash Collision Attack**
- **Threat**: Attacker sends keys that hash to same engine
- **Mitigation**: Use FNV-1a (resistant to trivial collisions)
- **Future**: Keyed hash function (SipHash) with secret seed

**Queue Flooding**
- **Threat**: Attacker floods one engine with intents
- **Mitigation**: Backpressure (ErrQueueFull) per-engine
- **Future**: Rate limiting per key prefix

---

## Alternative: Consistent Hashing (Future Work)

If hot key or dynamic scaling becomes critical:

### Implementation Sketch
```go
type ConsistentHashRouter struct {
    ring     []ringNode
    hashFunc func(string) uint64
}

type ringNode struct {
    hash      uint64
    engineIdx int
}

func (r *ConsistentHashRouter) Route(intent Intent) Engine {
    hash := r.hashFunc(intent.Key)
    idx := sort.Search(len(r.ring), func(i int) bool {
        return r.ring[i].hash >= hash
    })
    if idx == len(r.ring) {
        idx = 0
    }
    return r.engines[r.ring[idx].engineIdx]
}
```

**Cost/Benefit**:
- ➕ Graceful scaling (add/remove engines)
- ➕ Virtual nodes reduce variance
- ➖ 3-5× slower routing (binary search)
- ➖ More complex implementation
- ➖ Memory overhead for ring

**Recommendation**: Only if scaling is frequent (>1/day)

---

## Conclusion

**Recommendation**: Implement Hash-Based Sharding with FNV-1a

**Rationale**:
1. ✅ **Correctness**: Deterministic routing ensures same-key matching
2. ✅ **Performance**: <30ns overhead, 10M+ routing decisions/sec
3. ✅ **Simplicity**: ~100 LOC, easy to test and maintain
4. ✅ **Scalability**: Linear scaling to N engines validated by theory
5. ✅ **Production Ready**: Proven pattern from distributed systems

**Expected Results**:
- **2 engines**: ~1.5M intents/sec (1.9× single engine)
- **4 engines**: ~2.9M intents/sec (3.6× single engine)
- **8 engines**: ~5.6M intents/sec (7.0× single engine)
- **16 engines**: ~10.8M intents/sec (13.5× single engine)

**Next Steps**:
1. Implement HashRouter + RouterEngine
2. Write comprehensive tests
3. Benchmark scaling from 1→16 engines
4. Document performance results
5. Gather feedback before production deployment

---

## References

- [Consistent Hashing and Random Trees](https://www.akamai.com/us/en/multimedia/documents/technical-publication/consistent-hashing-and-random-trees-distributed-caching-protocols-for-relieving-hot-spots-on-the-world-wide-web-technical-publication.pdf)
- [The FNV Hash Function](http://www.isthe.com/chongo/tech/comp/fnv/)
- [Redis Cluster Specification](https://redis.io/topics/cluster-spec)
- [Kafka Partitioning](https://kafka.apache.org/documentation/#intro_concepts_and_terms)

---

**Document Status**: DRAFT - Ready for Review
**Author**: AI Assistant
**Date**: December 28, 2025
**Next Review**: After implementation & benchmarking
