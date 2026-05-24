package engine

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

// TestInvariant1_NoIntentLost verifies that all intents are accounted for:
// #intents_joined = #matched + #cancelled + #expired
func TestInvariant1_NoIntentLost(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		numIntents  int
		groupSize   int
		timeout     time.Duration
		cancelRate  float64 // 0.0 to 1.0
		expectedMin int     // minimum expected matches
	}{
		{
			name:        "all_matched_no_loss",
			numIntents:  100,
			groupSize:   2,
			timeout:     30 * time.Second,
			cancelRate:  0.0,
			expectedMin: 50,
		},
		{
			name:        "with_cancellations",
			numIntents:  100,
			groupSize:   2,
			timeout:     30 * time.Second,
			cancelRate:  0.2, // 20% cancel rate
			expectedMin: 40,
		},
		{
			name:        "with_timeouts",
			numIntents:  50,
			groupSize:   2,
			timeout:     100 * time.Millisecond,
			cancelRate:  0.0,
			expectedMin: 0, // some may timeout
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := matchloop.Config{
				GroupSize:     tt.groupSize,
				MaxWait:       tt.timeout,
				EventBuffer:   1000,
				MatchBuffer:   1000,
				EnableMetrics: true,
			}

			eng := New(cfg)
			eng.Start()
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				eng.Shutdown(ctx)
			}()

			// Track all submissions
			var (
				submitted  int64
				matched    int64
				cancelled  int64
				mu         sync.Mutex
				tickets    = make(map[string]matchloop.Ticket)
				intentSeen = make(map[string]bool)
			)

			matchWg := sync.WaitGroup{}
			matchWg.Add(1)
			go func() {
				defer matchWg.Done()
				for match := range eng.Matches() {
					for _, intent := range match.Intents {
						atomic.AddInt64(&matched, 1)
						mu.Lock()
						if intentSeen[intent.ID] {
							t.Errorf("INVARIANT VIOLATION: Intent %s matched multiple times", intent.ID)
						}
						intentSeen[intent.ID] = true
						mu.Unlock()
					}
				}
			}()

			submitWg := sync.WaitGroup{}
			for i := 0; i < tt.numIntents; i++ {
				submitWg.Add(1)
				go func(id int) {
					defer submitWg.Done()

					intent := matchloop.Intent{
						ID:        fmt.Sprintf("intent-%d", id),
						Type:      matchloop.IntentType(id%2 + 1),
						Key:       "TEST",
						Priority:  1000,
						Timestamp: time.Now(),
					}

					ticket, err := eng.Join(intent)
					if err != nil {
						t.Errorf("Failed to join intent: %v", err)
						return
					}

					atomic.AddInt64(&submitted, 1)
					mu.Lock()
					tickets[intent.ID] = ticket
					mu.Unlock()

					// Randomly cancel some intents
					if tt.cancelRate > 0 && float64(id%100)/100.0 < tt.cancelRate {
						time.Sleep(time.Duration(id%10) * time.Millisecond)
						if ticket.Cancel() {
							atomic.AddInt64(&cancelled, 1)
						}
					}
				}(i)
			}

			submitWg.Wait()
			time.Sleep(tt.timeout + 500*time.Millisecond)

			metrics := eng.GetMetrics()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			eng.Shutdown(ctx)
			cancel()

			matchWg.Wait()

			// INVARIANT 1: Verify accounting
			totalAccounted := metrics.IntentsMatched + metrics.IntentsCancelled + metrics.IntentsTimedOut
			if totalAccounted != metrics.IntentsAdded {
				t.Errorf("INVARIANT 1 VIOLATED: Intents lost!\n"+
					"  Submitted:  %d\n"+
					"  Matched:    %d\n"+
					"  Cancelled:  %d\n"+
					"  Timed Out:  %d\n"+
					"  Total:      %d (expected %d)",
					metrics.IntentsAdded,
					metrics.IntentsMatched,
					metrics.IntentsCancelled,
					metrics.IntentsTimedOut,
					totalAccounted,
					metrics.IntentsAdded)
			}

			// Verify minimum match count
			if int(metrics.MatchesCreated) < tt.expectedMin {
				t.Logf("Warning: Only %d matches created (expected min %d)", metrics.MatchesCreated, tt.expectedMin)
			}

			t.Logf("✓ Invariant 1 verified: %d submitted = %d matched + %d cancelled + %d timed out",
				metrics.IntentsAdded,
				metrics.IntentsMatched,
				metrics.IntentsCancelled,
				metrics.IntentsTimedOut)
		})
	}
}

// TestInvariant2_NoDoubleMatching verifies that no intent is matched more than once
func TestInvariant2_NoDoubleMatching(t *testing.T) {
	t.Parallel()

	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       30 * time.Second,
		EventBuffer:   10000,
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

	const numIntents = 1000

	var (
		mu          sync.Mutex
		matchedOnce = make(map[string]bool)
		doubleMatch = make([]string, 0)
		matchCount  atomic.Int64
	)

	// Collect matches and track double-matching
	go func() {
		for match := range eng.Matches() {
			matchCount.Add(1)
			for _, intent := range match.Intents {
				mu.Lock()
				if matchedOnce[intent.ID] {
					doubleMatch = append(doubleMatch, intent.ID)
					t.Errorf("INVARIANT 2 VIOLATED: Intent %s matched twice!", intent.ID)
				}
				matchedOnce[intent.ID] = true
				mu.Unlock()
			}
		}
	}()

	// Submit intents rapidly to stress test
	var wg sync.WaitGroup
	for i := 0; i < numIntents; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			intent := matchloop.Intent{
				ID:        fmt.Sprintf("intent-%d", id),
				Type:      matchloop.IntentType(id%2 + 1),
				Key:       "TEST",
				Priority:  id % 10, // varying priorities
				Timestamp: time.Now(),
			}

			if _, err := eng.Join(intent); err != nil {
				t.Logf("Failed to join intent %d: %v", id, err)
			}
		}(i)
	}

	wg.Wait()
	time.Sleep(2 * time.Second) // Let matches process

	mu.Lock()
	defer mu.Unlock()

	if len(doubleMatch) > 0 {
		t.Errorf("INVARIANT 2 VIOLATED: %d intents were matched multiple times: %v",
			len(doubleMatch), doubleMatch[:min(10, len(doubleMatch))])
	} else {
		t.Logf("✓ Invariant 2 verified: All %d matched intents were unique (from %d matches)",
			len(matchedOnce), matchCount.Load())
	}
}

// TestInvariant3_FIFOFairness verifies FIFO ordering within same priority
func TestInvariant3_FIFOFairness(t *testing.T) {
	t.Parallel()

	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       30 * time.Second,
		EventBuffer:   1000,
		MatchBuffer:   1000,
		EnableMetrics: true,
	}

	eng := New(cfg)
	eng.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		eng.Shutdown(ctx)
	}()

	const samePriorityIntents = 20
	priority := 1000

	var (
		mu              sync.Mutex
		matchedOrder    = make([]string, 0)
		submissionTimes = make(map[string]time.Time)
		fifoViolations  = 0
	)

	// Collect matches
	go func() {
		for match := range eng.Matches() {
			mu.Lock()
			for _, intent := range match.Intents {
				matchedOrder = append(matchedOrder, intent.ID)
			}
			mu.Unlock()
		}
	}()

	// Submit intents with same priority but different timestamps
	for i := 0; i < samePriorityIntents; i++ {
		intentID := fmt.Sprintf("fifo-%02d", i)
		now := time.Now()

		intent := matchloop.Intent{
			ID:        intentID,
			Type:      matchloop.IntentType(i%2 + 1),
			Key:       "TEST",
			Priority:  priority,
			Timestamp: now,
		}

		submissionTimes[intentID] = now

		if _, err := eng.Join(intent); err != nil {
			t.Errorf("Failed to join intent: %v", err)
		}

		// Small delay to ensure timestamp ordering
		time.Sleep(1 * time.Millisecond)
	}

	time.Sleep(2 * time.Second) // Let matches process

	mu.Lock()
	defer mu.Unlock()

	// Verify FIFO within same priority
	for i := 1; i < len(matchedOrder); i++ {
		curr := matchedOrder[i]
		prev := matchedOrder[i-1]

		currTime := submissionTimes[curr]
		prevTime := submissionTimes[prev]

		// If both have same priority and current is earlier but matched later, violation
		if currTime.Before(prevTime) {
			fifoViolations++
			t.Logf("FIFO violation: %s (submitted at %v) matched before %s (submitted at %v)",
				prev, prevTime, curr, currTime)
		}
	}

	if fifoViolations > 0 {
		t.Errorf("INVARIANT 3 VIOLATED: %d FIFO ordering violations detected", fifoViolations)
	} else {
		t.Logf("✓ Invariant 3 verified: FIFO ordering maintained for %d intents at priority %d",
			len(matchedOrder), priority)
	}
}

// TestInvariant4_CancelDeterminism verifies cancel behavior is deterministic
func TestInvariant4_CancelDeterminism(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		cancelBefore  bool // cancel before matching opportunity
		expectMatched bool
	}{
		{
			name:          "cancel_before_match",
			cancelBefore:  true,
			expectMatched: false,
		},
		{
			name:          "cancel_after_match",
			cancelBefore:  false,
			expectMatched: true,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := matchloop.Config{
				GroupSize:     2,
				MaxWait:       5 * time.Second,
				EventBuffer:   100,
				MatchBuffer:   100,
				EnableMetrics: true,
			}

			eng := New(cfg)
			eng.Start()
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				eng.Shutdown(ctx)
			}()

			var (
				mu             sync.Mutex
				matchedIntents = make(map[string]bool)
			)

			// Collect matches
			go func() {
				for match := range eng.Matches() {
					mu.Lock()
					for _, intent := range match.Intents {
						matchedIntents[intent.ID] = true
					}
					mu.Unlock()
				}
			}()

			// Submit first intent
			intent1 := matchloop.Intent{
				ID:        "cancel-test-1",
				Type:      matchloop.IntentBuy,
				Key:       "TEST",
				Priority:  1000,
				Timestamp: time.Now(),
			}

			ticket1, err := eng.Join(intent1)
			if err != nil {
				t.Fatalf("Failed to join intent: %v", err)
			}

			if tt.cancelBefore {
				// Cancel immediately before match opportunity
				time.Sleep(10 * time.Millisecond)
				cancelled := ticket1.Cancel()
				if !cancelled {
					t.Logf("Warning: Cancel returned false")
				}
				time.Sleep(50 * time.Millisecond)
			}

			// Submit matching intent
			intent2 := matchloop.Intent{
				ID:        "cancel-test-2",
				Type:      matchloop.IntentSell,
				Key:       "TEST",
				Priority:  1000,
				Timestamp: time.Now(),
			}

			_, err = eng.Join(intent2)
			if err != nil {
				t.Fatalf("Failed to join intent: %v", err)
			}

			if !tt.cancelBefore {
				// Wait for match to happen
				time.Sleep(100 * time.Millisecond)
				// Try to cancel after match
				cancelled := ticket1.Cancel()
				t.Logf("Cancel after match returned: %v", cancelled)
			}

			time.Sleep(500 * time.Millisecond)

			mu.Lock()
			wasMatched := matchedIntents[intent1.ID]
			mu.Unlock()

			if wasMatched != tt.expectMatched {
				t.Errorf("INVARIANT 4 VIOLATED: Intent %s - expected matched=%v, got matched=%v",
					intent1.ID, tt.expectMatched, wasMatched)
			} else {
				t.Logf("✓ Invariant 4 verified: Cancel before match -> matched=%v (expected=%v)",
					wasMatched, tt.expectMatched)
			}
		})
	}
}

// TestInvariant5_TimeoutCorrectness verifies timeout behavior
func TestInvariant5_TimeoutCorrectness(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		timeout        time.Duration
		waitBeforeJoin time.Duration
		shouldTimeout  bool
	}{
		{
			name:           "expires_without_match",
			timeout:        200 * time.Millisecond,
			waitBeforeJoin: 0,
			shouldTimeout:  true,
		},
		{
			name:           "matches_before_timeout",
			timeout:        5 * time.Second,
			waitBeforeJoin: 0,
			shouldTimeout:  false,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := matchloop.Config{
				GroupSize:     2,
				MaxWait:       tt.timeout,
				EventBuffer:   100,
				MatchBuffer:   100,
				EnableMetrics: true,
			}

			eng := New(cfg)
			eng.Start()
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				eng.Shutdown(ctx)
			}()

			var (
				mu             sync.Mutex
				matchedIntents = make(map[string]bool)
			)

			// Collect matches
			go func() {
				for match := range eng.Matches() {
					mu.Lock()
					for _, intent := range match.Intents {
						matchedIntents[intent.ID] = true
					}
					mu.Unlock()
				}
			}()

			// Submit intent
			intent1 := matchloop.Intent{
				ID:        "timeout-test-1",
				Type:      matchloop.IntentBuy,
				Key:       "TEST",
				Priority:  1000,
				Timestamp: time.Now(),
			}

			_, err := eng.Join(intent1)
			if err != nil {
				t.Fatalf("Failed to join intent: %v", err)
			}

			if !tt.shouldTimeout {
				// Submit matching intent quickly
				time.Sleep(50 * time.Millisecond)
				intent2 := matchloop.Intent{
					ID:        "timeout-test-2",
					Type:      matchloop.IntentSell,
					Key:       "TEST",
					Priority:  1000,
					Timestamp: time.Now(),
				}
				eng.Join(intent2)
			}

			// Wait for timeout + buffer
			time.Sleep(tt.timeout + 500*time.Millisecond)

			metrics := eng.GetMetrics()
			mu.Lock()
			wasMatched := matchedIntents[intent1.ID]
			mu.Unlock()

			if tt.shouldTimeout {
				// Should have timed out
				if wasMatched {
					t.Errorf("INVARIANT 5 VIOLATED: Intent matched after timeout")
				}
				if metrics.IntentsTimedOut == 0 {
					t.Errorf("INVARIANT 5 VIOLATED: No timeouts recorded but intent should have timed out")
				} else {
					t.Logf("✓ Invariant 5 verified: Intent timed out correctly after %v", tt.timeout)
				}
			} else {
				// Should have matched
				if !wasMatched {
					t.Errorf("INVARIANT 5 VIOLATED: Intent did not match before timeout")
				} else {
					t.Logf("✓ Invariant 5 verified: Intent matched before timeout")
				}
			}
		})
	}
}

// TestInvariant5_TimeoutCancelRace verifies timeout cannot race with cancel
func TestInvariant5_TimeoutCancelRace(t *testing.T) {
	t.Parallel()

	cfg := matchloop.Config{
		GroupSize:     2,
		MaxWait:       100 * time.Millisecond,
		EventBuffer:   100,
		MatchBuffer:   100,
		EnableMetrics: true,
	}

	eng := New(cfg)
	eng.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		eng.Shutdown(ctx)
	}()

	const concurrentIntents = 100

	var (
		mu             sync.Mutex
		matchedIntents = make(map[string]bool)
	)

	// Collect matches
	go func() {
		for match := range eng.Matches() {
			mu.Lock()
			for _, intent := range match.Intents {
				matchedIntents[intent.ID] = true
			}
			mu.Unlock()
		}
	}()

	// Submit many intents and race cancel vs timeout
	var wg sync.WaitGroup
	for i := 0; i < concurrentIntents; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			intent := matchloop.Intent{
				ID:        fmt.Sprintf("race-%d", id),
				Type:      matchloop.IntentBuy,
				Key:       "TEST",
				Priority:  1000,
				Timestamp: time.Now(),
			}

			ticket, err := eng.Join(intent)
			if err != nil {
				return
			}

			// Race: try to cancel around the same time as timeout
			time.Sleep(90 * time.Millisecond) // Just before timeout
			ticket.Cancel()
		}(i)
	}

	wg.Wait()
	time.Sleep(500 * time.Millisecond)

	metrics := eng.GetMetrics()

	// Verify accounting is still correct (no race condition double-counting)
	totalAccounted := metrics.IntentsMatched + metrics.IntentsCancelled + metrics.IntentsTimedOut
	if totalAccounted != metrics.IntentsAdded {
		t.Errorf("INVARIANT 5 VIOLATED: Race condition detected in accounting!\n"+
			"  Added:      %d\n"+
			"  Matched:    %d\n"+
			"  Cancelled:  %d\n"+
			"  Timed Out:  %d\n"+
			"  Total:      %d",
			metrics.IntentsAdded,
			metrics.IntentsMatched,
			metrics.IntentsCancelled,
			metrics.IntentsTimedOut,
			totalAccounted)
	} else {
		t.Logf("✓ Invariant 5 verified: No race conditions between cancel and timeout (tested %d intents)", concurrentIntents)
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
