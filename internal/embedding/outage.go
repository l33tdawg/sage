package embedding

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrProviderUnavailable identifies a transport, timeout, throttling, capacity or
// upstream 5xx failure. Callers must not fan a failed batch out into per-item
// retries when this appears: the failure isn't specific to one input.
var ErrProviderUnavailable = errors.New("embedding provider unavailable")

// ErrProviderBusy means local capacity was exhausted before an HTTP attempt.
// It must not trip the circuit or mark unattempted rows as failed.
var ErrProviderBusy = fmt.Errorf("%w: local concurrency limit reached", ErrProviderUnavailable)

func IsProviderUnavailable(err error) bool {
	return errors.Is(err, ErrProviderUnavailable)
}

// providerContextError preserves context.DeadlineExceeded for errors.Is while
// also marking the exhausted operation as a provider outage. CachedProvider
// runs remote calls under its own timeout context, so a bare deadline there is
// evidence the remote provider did not answer, not that a caller cancelled.
func providerContextError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %w", ErrProviderUnavailable, err)
	}
	return err
}

// providerFailureCooldown bounds how often a wedged remote provider is probed
// again. A variable so tests can advance a fake clock instead of sleeping.
var providerFailureCooldown = 15 * time.Second

// providerCircuit stops concurrent callers and repair workers from repeatedly
// hammering a provider after an operation has exhausted its own retry budget.
// While open it fails fast; after the cooldown it admits one half-open probe.
type providerCircuit struct {
	mu         sync.Mutex
	inFlight   int
	generation uint64
	openUntil  time.Time
	probing    bool
	now        func() time.Time
	cooldown   time.Duration
}

func newProviderCircuit() *providerCircuit {
	return &providerCircuit{now: time.Now, cooldown: providerFailureCooldown}
}

// before gates an embed operation. While the circuit is open every caller fails
// fast. After the cooldown, exactly one recovery probe is admitted. Each
// admitted operation must pass its generation back to settle. A positive
// limit also bounds concurrent operations admitted for this caller.
func (c *providerCircuit) before(limit int) (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.openUntil.IsZero() && c.now().Before(c.openUntil) {
		return 0, fmt.Errorf("%w: cooling down after provider failures", ErrProviderUnavailable)
	}
	if c.probing {
		return 0, fmt.Errorf("%w: recovery probe in progress", ErrProviderUnavailable)
	}
	if limit > 0 && c.inFlight >= limit {
		return 0, ErrProviderBusy
	}
	c.probing = !c.openUntil.IsZero()
	c.inFlight++
	return c.generation, nil
}

// blocked is a read-only health check. It reports an open circuit without
// consuming the single recovery probe reserved for the next embed request.
func (c *providerCircuit) blocked() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.openUntil.IsZero() && c.now().Before(c.openUntil) {
		return fmt.Errorf("%w: cooling down after provider failures", ErrProviderUnavailable)
	}
	return nil
}

func (c *providerCircuit) settle(generation uint64, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inFlight--
	// A call admitted before the outage cannot cancel the cooldown, release
	// another call's recovery probe, or reopen the circuit after recovery.
	if generation != c.generation {
		return
	}
	switch {
	case err == nil:
		c.openUntil = time.Time{}
		c.probing = false
	case errors.Is(err, ErrProviderUnavailable), errors.Is(err, context.DeadlineExceeded):
		c.generation++
		c.openUntil = c.now().Add(c.cooldown)
		c.probing = false
	case errors.Is(err, context.Canceled):
		// An explicit caller cancellation is not evidence the provider is
		// unhealthy. Release a half-open probe without opening the circuit.
		c.probing = false
	default:
		// A 4xx or malformed response proves the provider answered, so close the
		// circuit and let the next caller try again.
		c.openUntil = time.Time{}
		c.probing = false
	}
}
