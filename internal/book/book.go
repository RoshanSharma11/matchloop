package book

import (
	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

type Book struct {
	Key string

	// Internal queues (owned by event loop)
	Buys  Queue
	Sells Queue

	// Intent tracking for all intents in this book (by ID)
	intentIndex map[string]*matchloop.Intent
}

type Queue interface {
	Len() int
	Push(intent matchloop.Intent)
	Pop() (matchloop.Intent, bool)
	Remove(intentID string) bool
	Peek() (matchloop.Intent, bool)
	Contains(intentID string) bool
	Clear()
}

// NewBook creates a new order book for a given key
func NewBook(key string) *Book {
	return &Book{
		Key:         key,
		Buys:        NewPriorityQueue(),
		Sells:       NewPriorityQueue(),
		intentIndex: make(map[string]*matchloop.Intent, 256),
	}
}

// AddIntent adds an intent to the appropriate queue
func (b *Book) AddIntent(intent matchloop.Intent) {
	// Store in index
	intentCopy := intent
	b.intentIndex[intent.ID] = &intentCopy

	// Add to appropriate queue
	switch intent.Type {
	case matchloop.IntentBuy:
		b.Buys.Push(intent)
	case matchloop.IntentSell:
		b.Sells.Push(intent)
	default:
		// For generic intents, add to buys queue
		b.Buys.Push(intent)
	}
}

// RemoveIntent removes an intent from the book by ID
func (b *Book) RemoveIntent(intentID string) bool {
	intent, exists := b.intentIndex[intentID]
	if !exists {
		return false
	}

	// Remove from index
	delete(b.intentIndex, intentID)

	// Remove from appropriate queue
	switch intent.Type {
	case matchloop.IntentBuy:
		return b.Buys.Remove(intentID)
	case matchloop.IntentSell:
		return b.Sells.Remove(intentID)
	default:
		return b.Buys.Remove(intentID)
	}
}

// RemoveIntentFromIndex removes intent only from the index (queue already removed)
// This is used by the matcher after popping intents from queues
func (b *Book) RemoveIntentFromIndex(intentID string) {
	delete(b.intentIndex, intentID)
}

// GetIntent retrieves an intent by ID
func (b *Book) GetIntent(intentID string) (matchloop.Intent, bool) {
	intent, exists := b.intentIndex[intentID]
	if !exists {
		return matchloop.Intent{}, false
	}
	return *intent, true
}

// Contains checks if an intent exists in the book
func (b *Book) Contains(intentID string) bool {
	_, exists := b.intentIndex[intentID]
	return exists
}

// TotalSize returns the total number of intents in the book
func (b *Book) TotalSize() int {
	return len(b.intentIndex)
}

// Clear removes all intents from the book
func (b *Book) Clear() {
	b.Buys.Clear()
	b.Sells.Clear()
	b.intentIndex = make(map[string]*matchloop.Intent, 256)
}

// GetAllIntents returns all intent IDs in the book
func (b *Book) GetAllIntents() []string {
	ids := make([]string, 0, len(b.intentIndex))
	for id := range b.intentIndex {
		ids = append(ids, id)
	}
	return ids
}
