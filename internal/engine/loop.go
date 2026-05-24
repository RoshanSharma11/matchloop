package engine

import (
	"time"

	"github.com/RoshanSharma11/matchloop/internal/book"
	"github.com/RoshanSharma11/matchloop/internal/events"
)

// Run executes the main event loop (single-owner of all state)
func (e *Engine) Run() {
	defer close(e.doneCh)
	defer close(e.matchCh)
	defer e.state.Store(stateStopped)

	// Initialize state with preallocated capacity
	books := make(map[string]*book.Book)    // key -> book
	timers := newTimerHeap()                // timeout management
	tickets := make(map[string]interface{}) // intentID -> ticket
	intentToKey := make(map[string]string)  // intentID -> key

	var timerCh <-chan time.Time
	if e.cfg.MaxWait > 0 {
		ticker := time.NewTicker(100 * time.Millisecond) // check every 100ms
		defer ticker.Stop()
		timerCh = ticker.C
	}

	running := true

	for running {
		// Update metrics - event queue depth
		e.metrics.RecordEventQueueDepth(len(e.eventCh))

		select {
		case ev := <-e.eventCh:
			e.handleEvent(ev, books, timers, tickets, intentToKey)

		case now := <-timerCh:
			// Process expired timers
			e.handleTimeouts(now, books, timers, tickets, intentToKey)

		case <-e.shutdownCh:
			running = false
		}

		// ---- MATCHING PHASE (ALWAYS AFTER STATE CHANGE) ----
		// Run matching on all books that may have changed
		e.runMatching(books, tickets, intentToKey)
	}

	// ---- CLEANUP PHASE ----
	e.drainAndCleanup(books, tickets)
}

// handleEvent processes a single event
func (e *Engine) handleEvent(
	ev events.Event,
	books map[string]*book.Book,
	timers *TimerHeap,
	tickets map[string]interface{},
	intentToKey map[string]string,
) {
	switch v := ev.(type) {
	case events.JoinEvent:
		e.handleJoin(v, books, timers, tickets, intentToKey)

	case events.CancelEvent:
		e.handleCancel(v, books, timers, tickets, intentToKey)

	case events.TimeoutEvent:
		e.handleTimeout(v, books, timers, tickets, intentToKey)
	}
}

// handleJoin processes a join event
func (e *Engine) handleJoin(
	ev events.JoinEvent,
	books map[string]*book.Book,
	timers *TimerHeap,
	tickets map[string]interface{},
	intentToKey map[string]string,
) {
	intent := ev.Intent

	b, exists := books[intent.Key]
	if !exists {
		b = book.NewBook(intent.Key)
		books[intent.Key] = b
	}

	b.AddIntent(intent)
	intentToKey[intent.ID] = intent.Key

	// Add timeout if configured
	if e.cfg.MaxWait > 0 {
		expiresAt := intent.Timestamp.Add(e.cfg.MaxWait)
		timers.Add(intent.ID, expiresAt)
	}

	e.metrics.RecordIntentAdded(intent.Key)
	e.updateQueueDepthMetrics(books)
}

// handleCancel processes a cancel event
func (e *Engine) handleCancel(
	ev events.CancelEvent,
	books map[string]*book.Book,
	timers *TimerHeap,
	tickets map[string]interface{},
	intentToKey map[string]string,
) {
	intentID := ev.IntentID

	key, exists := intentToKey[intentID]
	if !exists {
		return // intent not found (may have already been matched)
	}

	b, exists := books[key]
	if !exists {
		return
	}

	if b.RemoveIntent(intentID) {
		timers.Remove(intentID)
		delete(intentToKey, intentID)
		delete(tickets, intentID)

		e.metrics.RecordIntentCancelled(key)
		e.updateQueueDepthMetrics(books)
	}
}

// handleTimeout processes a timeout event
func (e *Engine) handleTimeout(
	ev events.TimeoutEvent,
	books map[string]*book.Book,
	timers *TimerHeap,
	tickets map[string]interface{},
	intentToKey map[string]string,
) {
	intentID := ev.IntentID

	key, exists := intentToKey[intentID]
	if !exists {
		return
	}

	b, exists := books[key]
	if !exists {
		return
	}

	if b.RemoveIntent(intentID) {
		delete(intentToKey, intentID)
		delete(tickets, intentID)

		e.metrics.RecordIntentTimeout(key)
		e.updateQueueDepthMetrics(books)
	}
}

// handleTimeouts checks for and processes expired intents
func (e *Engine) handleTimeouts(
	now time.Time,
	books map[string]*book.Book,
	timers *TimerHeap,
	tickets map[string]interface{},
	intentToKey map[string]string,
) {
	expired := timers.PopExpired(now)

	for _, intentID := range expired {
		e.handleTimeout(events.TimeoutEvent{
			IntentID: intentID,
			Time:     now,
		}, books, timers, tickets, intentToKey)
	}
}

// runMatching runs the matcher on all books
func (e *Engine) runMatching(
	books map[string]*book.Book,
	tickets map[string]interface{},
	intentToKey map[string]string,
) {
	for _, b := range books {
		matches := e.matcher.Match(b)

		for _, match := range matches {
			// Record match timing
			if len(match.Intents) > 0 {
				oldestTimestamp := match.Intents[0].Timestamp
				for _, intent := range match.Intents {
					if intent.Timestamp.Before(oldestTimestamp) {
						oldestTimestamp = intent.Timestamp
					}
				}
				latency := match.MatchedAt.Sub(oldestTimestamp)
				e.metrics.RecordMatch(match.Key, len(match.Intents), latency)
			}

			// Remove matched intents from book's internal tracking and our tracking
			for _, intent := range match.Intents {
				// Remove from book's intentIndex
				b.RemoveIntentFromIndex(intent.ID)
				// Remove from engine tracking
				delete(intentToKey, intent.ID)
				delete(tickets, intent.ID)
			}

			// Send match (non-blocking to prevent deadlock)
			select {
			case e.matchCh <- match:
				// Successfully sent
			default:
				// Match buffer full - record drop
				e.metrics.RecordMatchDropped(b.Key)
			}
		}
	}

	e.updateQueueDepthMetrics(books)
}

func (e *Engine) updateQueueDepthMetrics(books map[string]*book.Book) {
	totalDepth := 0
	for _, b := range books {
		depth := b.TotalSize()
		totalDepth += depth
		e.metrics.RecordQueueDepth(b.Key, depth)
	}
}

func (e *Engine) drainAndCleanup(
	books map[string]*book.Book,
	tickets map[string]interface{},
) {
	for key, b := range books {
		intentIDs := b.GetAllIntents()
		for range intentIDs {
			e.metrics.RecordIntentCancelled(key)
		}
		b.Clear()
	}

	for intentID := range tickets {
		delete(tickets, intentID)
	}
}
