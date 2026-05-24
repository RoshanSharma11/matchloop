package engine

import (
	"context"
	"time"
)

// ShutdownOptions configures shutdown behavior
type ShutdownOptions struct {
	// DrainTimeout is how long to wait for pending intents to be matched
	DrainTimeout time.Duration

	// ForceCancel if true, will cancel all pending intents after drain timeout
	ForceCancel bool
}

// DefaultShutdownOptions returns default shutdown configuration
func DefaultShutdownOptions() ShutdownOptions {
	return ShutdownOptions{
		DrainTimeout: 5 * time.Second,
		ForceCancel:  true,
	}
}

// ShutdownWithOptions performs a graceful shutdown with custom options
func (e *Engine) ShutdownWithOptions(ctx context.Context, opts ShutdownOptions) error {
	if !e.state.CompareAndSwap(stateRunning, stateShuttingDown) {
		// Already shutting down or stopped
		return nil
	}

	drainCtx, drainCancel := context.WithTimeout(ctx, opts.DrainTimeout)
	defer drainCancel()

	close(e.shutdownCh)

	// Wait for completion, drain timeout, or context cancellation
	select {
	case <-e.doneCh:
		return nil
	case <-drainCtx.Done():
		// Drain timeout exceeded - engine will cleanup remaining intents
		// Wait a bit more for final cleanup
		cleanupCtx, cleanupCancel := context.WithTimeout(ctx, 1*time.Second)
		defer cleanupCancel()

		select {
		case <-e.doneCh:
			return nil
		case <-cleanupCtx.Done():
			return cleanupCtx.Err()
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}

// WaitForDrain waits until all pending intents are either matched or cancelled
// Returns true if drained successfully, false if timeout
func (e *Engine) WaitForDrain(timeout time.Duration) bool {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			snapshot := e.GetMetrics()
			if snapshot.CurrentQueueDepth == 0 {
				return true
			}
		case <-ctx.Done():
			return false
		}
	}
}
