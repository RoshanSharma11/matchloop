package matcher

import (
	"time"

	"github.com/RoshanSharma11/matchloop/internal/book"
	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

// FIFOMatcher implements simple FIFO matching with configurable group size
type FIFOMatcher struct {
	groupSize int
}

// NewFIFOMatcher creates a new FIFO matcher
func NewFIFOMatcher(groupSize int) *FIFOMatcher {
	if groupSize < 2 {
		groupSize = 2
	}
	return &FIFOMatcher{
		groupSize: groupSize,
	}
}

// Match attempts to create matches from the book's queues
// Returns slice of matches found
func (m *FIFOMatcher) Match(b *book.Book) []matchloop.Match {
	matches := make([]matchloop.Match, 0, 8)

	// Try to match buy and sell sides
	for {
		match := m.tryMatch(b)
		if match == nil {
			break
		}
		matches = append(matches, *match)
	}

	return matches
}

// tryMatch attempts to create one match from available intents
func (m *FIFOMatcher) tryMatch(b *book.Book) *matchloop.Match {
	// Check if we have enough intents on both sides
	if b.Buys.Len() < m.groupSize/2 || b.Sells.Len() < m.groupSize/2 {
		return nil
	}

	// Preallocate intents slice with exact capacity to avoid growth
	intents := make([]matchloop.Intent, 0, m.groupSize)

	// Take from buys
	buysNeeded := m.groupSize / 2
	for i := 0; i < buysNeeded; i++ {
		if intent, ok := b.Buys.Pop(); ok {
			intents = append(intents, intent)
		} else {
			// Not enough buys, put back what we took
			m.putBackIntents(b, intents)
			return nil
		}
	}

	// Take from sells
	sellsNeeded := m.groupSize - buysNeeded
	for i := 0; i < sellsNeeded; i++ {
		if intent, ok := b.Sells.Pop(); ok {
			intents = append(intents, intent)
		} else {
			// Not enough sells, put back what we took
			m.putBackIntents(b, intents)
			return nil
		}
	}

	// Create match
	return &matchloop.Match{
		Key:       b.Key,
		Intents:   intents,
		MatchedAt: time.Now(),
	}
}

// putBackIntents returns intents back to their queues
func (m *FIFOMatcher) putBackIntents(b *book.Book, intents []matchloop.Intent) {
	for _, intent := range intents {
		b.AddIntent(intent)
	}
}

// SimpleMatcher matches any available intents up to group size, regardless of type
type SimpleMatcher struct {
	groupSize int
}

// NewSimpleMatcher creates a new simple matcher that matches any intent types together
func NewSimpleMatcher(groupSize int) *SimpleMatcher {
	if groupSize < 2 {
		groupSize = 2
	}
	return &SimpleMatcher{
		groupSize: groupSize,
	}
}

// Match creates matches from any available intents
func (m *SimpleMatcher) Match(b *book.Book) []matchloop.Match {
	matches := make([]matchloop.Match, 0, 8)

	for {
		match := m.tryMatch(b)
		if match == nil {
			break
		}
		matches = append(matches, *match)
	}

	return matches
}

// tryMatch attempts to create one match from available intents
func (m *SimpleMatcher) tryMatch(b *book.Book) *matchloop.Match {
	totalIntents := b.Buys.Len() + b.Sells.Len()
	if totalIntents < m.groupSize {
		return nil
	}

	intents := make([]matchloop.Intent, 0, m.groupSize)

	// Collect intents from both queues until we have enough
	for len(intents) < m.groupSize {
		// Try buys first
		if intent, ok := b.Buys.Pop(); ok {
			intents = append(intents, intent)
			continue
		}

		// Then try sells
		if intent, ok := b.Sells.Pop(); ok {
			intents = append(intents, intent)
			continue
		}

		// Not enough intents
		m.putBackIntents(b, intents)
		return nil
	}

	return &matchloop.Match{
		Key:       b.Key,
		Intents:   intents,
		MatchedAt: time.Now(),
	}
}

// putBackIntents returns intents back to their queues
func (m *SimpleMatcher) putBackIntents(b *book.Book, intents []matchloop.Intent) {
	for _, intent := range intents {
		b.AddIntent(intent)
	}
}
