package matchloop

import (
	"time"
)

type Config struct {
	// GroupSize is the number of intents required to form a match
	GroupSize int

	// MaxWait is the maximum time an intent waits before timing out
	// Set to 0 to disable timeouts
	MaxWait time.Duration

	// EventBuffer is the size of the inbound event channel
	// Higher values allow more burst capacity but use more memory
	EventBuffer int

	// MatchBuffer is the size of the outbound match channel
	// Should be large enough to avoid blocking the event loop
	MatchBuffer int

	// EnableMetrics enables metric collection
	// Slight performance overhead when enabled
	EnableMetrics bool
}

// DefaultConfig returns a config with sensible defaults for production use
func DefaultConfig() Config {
	return Config{
		GroupSize:     2,
		MaxWait:       30 * time.Second,
		EventBuffer:   10000, // large enough for burst traffic
		MatchBuffer:   10000, // increased to reduce backpressure on event loop
		EnableMetrics: true,
	}
}

// Validate checks if the configuration is valid
func (c *Config) Validate() error {
	if c.GroupSize < 2 {
		return ErrInvalidGroupSize
	}
	if c.MaxWait < 0 {
		return ErrInvalidTimeout
	}
	if c.EventBuffer <= 0 {
		return ErrInvalidBuffer
	}
	if c.MatchBuffer <= 0 {
		return ErrInvalidBuffer
	}
	return nil
}

// WithDefaults fills in zero values with defaults
func (c *Config) WithDefaults() Config {
	cfg := *c

	if cfg.GroupSize == 0 {
		cfg.GroupSize = 2
	}
	if cfg.MaxWait == 0 {
		cfg.MaxWait = 30 * time.Second
	}
	if cfg.EventBuffer == 0 {
		cfg.EventBuffer = 10000
	}
	if cfg.MatchBuffer == 0 {
		cfg.MatchBuffer = 10000
	}

	return cfg
}
