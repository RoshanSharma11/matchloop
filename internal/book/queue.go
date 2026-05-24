package book

import (
	"container/heap"

	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

// priorityQueue implements a min-heap based on Priority and Timestamp for FIFO ordering
type priorityQueue struct {
	items []*intentItem
	index map[string]int // intentID -> heap index for O(1) lookup
}

type intentItem struct {
	intent matchloop.Intent
	index  int // index in heap
}

// Implement heap.Interface
func (pq *priorityQueue) Len() int { return len(pq.items) }

func (pq *priorityQueue) Less(i, j int) bool {
	// Higher priority first (lower value = higher priority)
	// Within same priority, FIFO (earlier timestamp first)
	if pq.items[i].intent.Priority == pq.items[j].intent.Priority {
		return pq.items[i].intent.Timestamp.Before(pq.items[j].intent.Timestamp)
	}
	return pq.items[i].intent.Priority < pq.items[j].intent.Priority
}

func (pq *priorityQueue) Swap(i, j int) {
	pq.items[i], pq.items[j] = pq.items[j], pq.items[i]
	pq.items[i].index = i
	pq.items[j].index = j
	pq.index[pq.items[i].intent.ID] = i
	pq.index[pq.items[j].intent.ID] = j
}

func (pq *priorityQueue) Push(x interface{}) {
	item := x.(*intentItem)
	item.index = len(pq.items)
	pq.items = append(pq.items, item)
	pq.index[item.intent.ID] = item.index
}

func (pq *priorityQueue) Pop() interface{} {
	old := pq.items
	n := len(old)
	item := old[n-1]
	old[n-1] = nil  // avoid memory leak
	item.index = -1 // mark as removed
	pq.items = old[0 : n-1]
	delete(pq.index, item.intent.ID)
	return item
}

// PriorityQueue implements Queue interface with heap-based priority ordering
type PriorityQueue struct {
	pq *priorityQueue
}

func NewPriorityQueue() *PriorityQueue {
	pq := &priorityQueue{
		items: make([]*intentItem, 0, 128),
		index: make(map[string]int),
	}
	heap.Init(pq)
	return &PriorityQueue{pq: pq}
}

func (q *PriorityQueue) Len() int {
	return q.pq.Len()
}

func (q *PriorityQueue) Push(intent matchloop.Intent) {
	item := &intentItem{intent: intent}
	heap.Push(q.pq, item)
}

func (q *PriorityQueue) Pop() (matchloop.Intent, bool) {
	if q.pq.Len() == 0 {
		return matchloop.Intent{}, false
	}
	item := heap.Pop(q.pq).(*intentItem)
	return item.intent, true
}

func (q *PriorityQueue) Remove(intentID string) bool {
	idx, exists := q.pq.index[intentID]
	if !exists {
		return false
	}
	heap.Remove(q.pq, idx)
	return true
}

func (q *PriorityQueue) Peek() (matchloop.Intent, bool) {
	if q.pq.Len() == 0 {
		return matchloop.Intent{}, false
	}
	return q.pq.items[0].intent, true
}

// Contains checks if an intent exists in the queue (O(1))
func (q *PriorityQueue) Contains(intentID string) bool {
	_, exists := q.pq.index[intentID]
	return exists
}

// Clear removes all items from the queue efficiently
func (q *PriorityQueue) Clear() {
	q.pq.items = q.pq.items[:0]
	// Create new map instead of iterating and deleting
	q.pq.index = make(map[string]int, 128)
}
