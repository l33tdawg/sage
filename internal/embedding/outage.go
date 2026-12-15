package embedding

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrProviderUnavailable identifies a transport, timeout, throttling or
// upstream 5xx failure. Callers must not fan a failed batch out into per-item
// retries when this appears: the provider is unhealthy, not one input.
var ErrProviderUnavailable = errors.New("embedding provider unavailable")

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
	mu        sync.Mutex
	openUntil time.Time
	probing   bool
	now       func() time.Time
	cooldown  time.Duration
}

func newProviderCircuit() *providerCircuit {
	return &providerCircuit{now: time.Now, cooldown: providerFailureCooldown}
}

// before gates an embed operation. While the circuit is open every caller fails
// fast. After the cooldown, exactly one recovery probe is admitted.
func (c *providerCircuit) before() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.openUntil.IsZero() {
		return nil
	}
	if c.now().Before(c.openUntil) {
		return fmt.Errorf("%w: cooling down after provider failures", ErrProviderUnavailable)
	}
	if c.probing {
		return fmt.Errorf("%w: recovery probe in progress", ErrProviderUnavailable)
	}
	c.probing = true
	return nil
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

func (c *providerCircuit) settle(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case err == nil:
		c.openUntil = time.Time{}
		c.probing = false
	case errors.Is(err, ErrProviderUnavailable), errors.Is(err, context.DeadlineExceeded):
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
