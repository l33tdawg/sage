package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/metrics"
)

type recoveringEmbedder struct{ probes atomic.Int32 }

func (p *recoveringEmbedder) Embed(context.Context, string) ([]float32, error) {
	return []float32{1, 0, 0}, nil
}
func (p *recoveringEmbedder) Dimension() int { return 3 }
func (p *recoveringEmbedder) Ready() bool    { return false }
func (p *recoveringEmbedder) Semantic() bool { return true }
func (p *recoveringEmbedder) Name() string   { return "recovering" }
func (p *recoveringEmbedder) Ping(context.Context) error {
	if p.probes.Add(1) == 1 {
		return fmt.Errorf("not ready yet")
	}
	return nil
}

func TestEmbedderWatchdogSignalsWhenProviderRecovers(t *testing.T) {
	oldInterval := embedderWatchdogInterval
	embedderWatchdogInterval = 10 * time.Millisecond
	t.Cleanup(func() { embedderWatchdogInterval = oldInterval })

	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{}, 1)
	provider := &recoveringEmbedder{}
	done := startEmbedderWatchdog(ctx, provider, metrics.NewHealthChecker(), zerolog.Nop(), nil, func() {
		select {
		case ready <- struct{}{}:
		default:
		}
	})

	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("healthy transition did not signal automatic repair")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("watchdog did not stop with node context")
	}
	require.GreaterOrEqual(t, provider.probes.Load(), int32(2))
}

func TestManagedStartRefreshesStaleReadiness(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	health := metrics.NewHealthChecker()
	health.SetCometBFTHealth(true)
	health.SetPostgresHealth(true)
	strict := func() int {
		w := httptest.NewRecorder()
		health.ReadinessHandler(w, httptest.NewRequest(http.MethodGet, "/ready?strict=1", nil))
		return w.Code
	}
	provider := &recoveringEmbedder{}
	started := make(chan struct{}, 1)
	ready := make(chan struct{}, 1)
	done := startEmbedderWatchdog(ctx, provider, health, zerolog.Nop(), started, func() {
		select {
		case ready <- struct{}{}:
		default:
		}
	})
	require.Eventually(t, func() bool { return strict() == http.StatusServiceUnavailable }, time.Second, time.Millisecond)

	// Both regular polling intervals exceed the deadline. Only a successful
	// start followed by a real provider probe should wake repair and /ready.
	runtime := &fakeManagedOllama{starts: make(chan struct{}, 1)}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		superviseManagedOllama(ctx, runtime, time.Minute, zerolog.Nop(), started)
	}()
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("managed startup left semantic recall degraded until the next poll")
	}
	require.Equal(t, int32(2), provider.probes.Load())
	require.Equal(t, http.StatusOK, strict())
	cancel()
	for _, exited := range []<-chan struct{}{done, stopped} {
		select {
		case <-exited:
		case <-time.After(time.Second):
			t.Fatal("startup worker did not stop")
		}
	}
}
