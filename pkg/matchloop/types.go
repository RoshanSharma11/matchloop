package matchloop

import (
	"errors"
	"time"
)

var (
	// Configuration errors
	ErrInvalidGroupSize = errors.New("group size must be at least 2")
	ErrInvalidTimeout   = errors.New("timeout must be non-negative")
	ErrInvalidBuffer    = errors.New("buffer size must be positive")

	// Engine errors
	ErrQueueFull     = errors.New("event queue is full")
	ErrShutdown      = errors.New("engine is shutting down")
	ErrInvalidIntent = errors.New("invalid intent")
	ErrEmptyIntentID = errors.New("intent ID cannot be empty")
	ErrEmptyKey      = errors.New("intent key cannot be empty")
)

type IntentType int

const (
	IntentUnknown IntentType = iota
	IntentBuy
	IntentSell
	IntentRequest
	IntentOffer
)

type Intent struct {
	ID        string
	Type      IntentType
	Key       string
	Priority  int
	Timestamp time.Time

	// Metadata can store additional context (e.g., user ID, quantity, price)
	Metadata map[string]interface{}
}

// Validate checks if the intent is valid
func (i *Intent) Validate() error {
	if i.ID == "" {
		return ErrEmptyIntentID
	}
	if i.Key == "" {
		return ErrEmptyKey
	}
	if i.Timestamp.IsZero() {
		i.Timestamp = time.Now()
	}
	return nil
}

type Match struct {
	Key       string
	Intents   []Intent
	MatchedAt time.Time
}
