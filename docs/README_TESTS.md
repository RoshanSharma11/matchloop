# Matchloop Test Suite

This directory contains comprehensive correctness and stress tests for the Matchloop matching engine.

## Test Philosophy

Matchloop tests are designed to verify **correctness first, performance second**. The test suite explicitly validates core invariants that must hold under all circumstances, then stress-tests the system under high load.

## Core Invariants

The following invariants are **guaranteed** by the matching engine and explicitly tested:

### ✅ Invariant 1: No Intent is Lost

**Guarantee**: Every submitted intent is accounted for exactly once.

```
#intents_added = #intents_matched + #intents_cancelled + #intents_timed_out
```

**Tests**:
- `TestInvariant1_NoIntentLost`: Verifies accounting under normal load
- All stress tests verify this invariant

**Why it matters**: Financial systems cannot lose transactions. Every intent must have a deterministic outcome.

### ✅ Invariant 2: No Intent is Matched Twice

**Guarantee**: Once an intent is matched, it is removed from all queues and cannot match again.

**Tests**:
- `TestInvariant2_NoDoubleMatching`: Tracks all matched intents and detects duplicates
- Tests with 1000+ concurrent intents

**Why it matters**: Double-matching would result in incorrect trades or duplicate fulfillment.

### ✅ Invariant 3: FIFO Fairness Within Priority

**Guarantee**: Intents with the same priority are matched in timestamp order (FIFO).

**Tests**:
- `TestInvariant3_FIFOFairness`: Submits intents with identical priority and verifies match order

**Why it matters**: Ensures fairness and prevents starvation. Users submitting at the same price level are served first-come-first-served.

### ✅ Invariant 4: Cancel is Deterministic

**Guarantee**:
- Cancel **before match**: Intent is never matched
- Cancel **after match**: Cancel has no effect (already matched)

**Tests**:
- `TestInvariant4_CancelDeterminism`: Tests both scenarios explicitly

**Why it matters**: Users must have predictable control over their intents. No race conditions between cancel and match.

### ✅ Invariant 5: Timeout Correctness

**Guarantee**:
- Expired intents are **never matched**
- Timeout and cancel **do not race** (one wins deterministically)

**Tests**:
- `TestInvariant5_TimeoutCorrectness`: Verifies intents timeout correctly
- `TestInvariant5_TimeoutCancelRace`: Tests 100+ concurrent cancel/timeout races

**Why it matters**: Stale orders must not execute. The system must handle the race between timeout and cancel correctly.

## Test Structure

### Invariant Tests (`invariants_test.go`)

Focused, deterministic tests that verify each invariant in isolation:

```bash
# Run all invariant tests
go test -v -run TestInvariant

# Run specific invariant
go test -v -run TestInvariant1_NoIntentLost
```

**Characteristics**:
- Parallel execution (where safe)
- Small, controlled input sizes
- Clear pass/fail criteria
- Detailed logging of violations

### Stress Tests (`stress_test.go`)

High-volume, concurrent workload tests:

```bash
# Run all stress tests (may take time)
go test -v -run TestStress

# Skip in short mode
go test -short
```

**Tests**:
1. **HighVolumeConcurrent**: 50,000 intents from 50 concurrent producers
2. **RapidCancellation**: Immediate cancellation patterns
3. **TimeoutStorm**: Mass timeout scenarios
4. **MixedWorkload**: Realistic production-like behavior

**What they verify**:
- All invariants hold under load
- No race conditions at scale
- Performance characteristics (throughput, latency)
- Memory stability

## Running Tests

### Quick Validation

```bash
# Run all tests (fast + slow)
go test -v ./internal/engine/...

# Run only fast tests
go test -short ./internal/engine/...
```

### Continuous Integration

```bash
# With race detector
go test -race -v ./internal/engine/...

# With coverage
go test -cover -coverprofile=coverage.out ./internal/engine/...
go tool cover -html=coverage.out
```

### Benchmarking

```bash
# Run benchmarks
go test -bench=. -benchmem ./internal/engine/...

# Profile CPU
go test -bench=. -cpuprofile=cpu.prof ./internal/engine/...
go tool pprof cpu.prof
```

## Expected Test Results

### Invariant Tests
- **Duration**: < 10 seconds total
- **Pass Rate**: 100% (any failure indicates a bug)
- **Flakiness**: 0% (deterministic)

### Stress Tests
- **Duration**: 30-60 seconds total
- **Pass Rate**: 100%
- **Min Throughput**: 10,000 intents/sec
- **Match Rate**: 70-95% (depends on workload)

## Test Maintenance

### Adding New Tests

When adding features, consider:

1. **Does it affect an invariant?** Add explicit invariant test
2. **Can it race?** Add concurrent stress test
3. **Does it change performance?** Add benchmark

### Test Naming Convention

```
TestInvariant[N]_[Description]     - Invariant verification
TestStress_[Scenario]              - High-load testing
Benchmark[Operation]               - Performance measurement
```

### Debugging Failed Tests

If an invariant test fails:

1. **Check the violation message**: Exact intent IDs and counts are logged
2. **Run with verbose logging**: `go test -v -run FailingTest`
3. **Enable race detector**: `go test -race -run FailingTest`
4. **Reduce concurrency**: Lower `numIntents` or `numProducers` to isolate
5. **Add strategic logging**: Instrument the event loop

## Performance Baselines

Measured on Apple M1 Pro (2021):

| Metric | Value |
|--------|-------|
| Throughput | 800K+ intents/sec |
| Latency (p50) | < 1ms |
| Latency (p99) | < 5ms |
| Match Rate | 95%+ (balanced workload) |
| Memory | Stable, bounded |

Your hardware may vary, but relative performance should be consistent.

## Common Issues

### Test Failures

**Flaky timeouts**: Increase `MaxWait` or buffer sizes in test config

**Race detector failures**: These indicate real bugs - investigate immediately

**Accounting mismatches**: Invariant 1 violation - critical bug

### Performance Degradation

**Throughput drop**: Check CPU utilization, GC pressure

**Latency spikes**: Monitor queue depths with metrics

**Memory growth**: Verify bounded buffer sizes

## Contributing

When adding tests:

1. ✅ Add to appropriate file (`invariants_test.go` or `stress_test.go`)
2. ✅ Document which invariant(s) are verified
3. ✅ Include clear pass/fail criteria
4. ✅ Add logging for debugging
5. ✅ Consider parallel execution safety

## References

- [Testing in Go](https://go.dev/doc/tutorial/add-a-test)
- [Race Detector](https://go.dev/doc/articles/race_detector)
- [Benchmarking](https://pkg.go.dev/testing#hdr-Benchmarks)
