package errors

import "errors"

var (
	// Engine errors
	ErrQueueFull        = errors.New("event queue is full")
	ErrShutdown         = errors.New("engine is shutting down")
	ErrInvalidIntent    = errors.New("invalid intent")
	ErrEmptyIntentID    = errors.New("intent ID cannot be empty")
	ErrEmptyKey         = errors.New("intent key cannot be empty")
	ErrInvalidGroupSize = errors.New("group size must be at least 2")
	ErrInvalidTimeout   = errors.New("timeout must be positive")
	ErrInvalidBuffer    = errors.New("buffer size must be positive")

	// Ticket errors
	ErrAlreadyCancelled = errors.New("ticket already cancelled")
	ErrTicketNotFound   = errors.New("ticket not found")

	// Book errors
	ErrIntentNotFound = errors.New("intent not found in queue")
)
