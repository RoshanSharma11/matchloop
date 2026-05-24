package engine

import (
	"container/heap"
	"time"
)

// timerEntry represents a timeout for an intent
type timerEntry struct {
	intentID  string
	expiresAt time.Time
	index     int // index in heap
}

// timerHeap implements a min-heap of timer entries ordered by expiration time
type timerHeap struct {
	entries []*timerEntry
	index   map[string]int // intentID -> heap index for O(1) lookup
}

func (h *timerHeap) Len() int { return len(h.entries) }

func (h *timerHeap) Less(i, j int) bool {
	return h.entries[i].expiresAt.Before(h.entries[j].expiresAt)
}

func (h *timerHeap) Swap(i, j int) {
	h.entries[i], h.entries[j] = h.entries[j], h.entries[i]
	h.entries[i].index = i
	h.entries[j].index = j
	h.index[h.entries[i].intentID] = i
	h.index[h.entries[j].intentID] = j
}

func (h *timerHeap) Push(x interface{}) {
	entry := x.(*timerEntry)
	entry.index = len(h.entries)
	h.entries = append(h.entries, entry)
	h.index[entry.intentID] = entry.index
}

func (h *timerHeap) Pop() interface{} {
	old := h.entries
	n := len(old)
	entry := old[n-1]
	old[n-1] = nil
	entry.index = -1
	h.entries = old[0 : n-1]
	delete(h.index, entry.intentID)
	return entry
}

// TimerHeap manages timeouts for intents
type TimerHeap struct {
	heap *timerHeap
}

func newTimerHeap() *TimerHeap {
	h := &timerHeap{
		entries: make([]*timerEntry, 0, 128),
		index:   make(map[string]int),
	}
	heap.Init(h)
	return &TimerHeap{heap: h}
}

// Add adds a timeout for an intent
func (t *TimerHeap) Add(intentID string, expiresAt time.Time) {
	entry := &timerEntry{
		intentID:  intentID,
		expiresAt: expiresAt,
	}
	heap.Push(t.heap, entry)
}

// Remove removes a timeout for an intent
func (t *TimerHeap) Remove(intentID string) bool {
	idx, exists := t.heap.index[intentID]
	if !exists {
		return false
	}
	heap.Remove(t.heap, idx)
	return true
}

// PeekNext returns the next timer to expire without removing it
func (t *TimerHeap) PeekNext() (intentID string, expiresAt time.Time, ok bool) {
	if t.heap.Len() == 0 {
		return "", time.Time{}, false
	}
	entry := t.heap.entries[0]
	return entry.intentID, entry.expiresAt, true
}

// PopExpired pops all expired timers up to the given time
func (t *TimerHeap) PopExpired(now time.Time) []string {
	expired := make([]string, 0, 8) // preallocate reasonable capacity

	for t.heap.Len() > 0 {
		entry := t.heap.entries[0]
		if entry.expiresAt.After(now) {
			break
		}

		entry = heap.Pop(t.heap).(*timerEntry)
		expired = append(expired, entry.intentID)
	}

	return expired
}

// Len returns the number of timers
func (t *TimerHeap) Len() int {
	return t.heap.Len()
}

// Contains checks if a timer exists for an intent
func (t *TimerHeap) Contains(intentID string) bool {
	_, exists := t.heap.index[intentID]
	return exists
}

// Clear removes all timers
func (t *TimerHeap) Clear() {
	t.heap.entries = t.heap.entries[:0]
	t.heap.index = make(map[string]int, 128)
}

// NextTick returns the duration until the next timer expires
// Returns 0 if a timer has already expired, or a large duration if no timers exist
func (t *TimerHeap) NextTick(now time.Time) time.Duration {
	if t.heap.Len() == 0 {
		return 24 * time.Hour // return large duration if no timers
	}

	next := t.heap.entries[0].expiresAt
	if next.Before(now) || next.Equal(now) {
		return 0
	}

	return next.Sub(now)
}
