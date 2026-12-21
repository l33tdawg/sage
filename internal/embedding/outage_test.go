package embedding

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProviderCircuitAllowsOneRecoveryProbe(t *testing.T) {
	now := time.Unix(100, 0)
	circuit := &providerCircuit{
		now:      func() time.Time { return now },
		cooldown: time.Minute,
	}

	first, err := circuit.before(0)
	require.NoError(t, err)
	circuit.settle(first, fmt.Errorf("%w: upstream down", ErrProviderUnavailable))
	_, err = circuit.before(0)
	require.ErrorIs(t, err, ErrProviderUnavailable)

	now = now.Add(time.Minute + time.Second)
	probe, err := circuit.before(0)
	require.NoError(t, err, "cooldown should admit one half-open probe")
	_, err = circuit.before(0)
	require.ErrorIs(t, err, ErrProviderUnavailable,
		"a second caller must not pile onto the in-flight probe")
	circuit.settle(probe, context.Canceled)
	retry, err := circuit.before(0)
	require.NoError(t, err, "a canceled probe must release the recovery slot")
	circuit.settle(retry, nil)
	_, err = circuit.before(0)
	require.NoError(t, err, "a successful probe should close the circuit")
}

func TestProviderCircuitIgnoresCompletionsFromBeforeOutage(t *testing.T) {
	now := time.Unix(100, 0)
	circuit := &providerCircuit{
		now:      func() time.Time { return now },
		cooldown: time.Minute,
	}
	// Admit overlapping calls and settle them in a fixed order without sleeps.
	admit := func() uint64 {
		t.Helper()
		generation, err := circuit.before(0)
		require.NoError(t, err)
		return generation
	}
	lateSuccess, lateCancel, lateFailure, outage := admit(), admit(), admit(), admit()
	circuit.settle(outage, ErrProviderUnavailable)
	circuit.settle(lateSuccess, nil)
	_, err := circuit.before(0)
	require.ErrorIs(t, err, ErrProviderUnavailable, "late success must not cancel cooldown")

	now = now.Add(time.Minute)
	probe := admit()
	circuit.settle(lateCancel, context.Canceled)
	_, err = circuit.before(0)
	require.ErrorIs(t, err, ErrProviderUnavailable, "late cancellation must not release the probe")

	circuit.settle(probe, nil)
	circuit.settle(lateFailure, context.DeadlineExceeded)
	_, err = circuit.before(0)
	require.NoError(t, err, "late failure must not undo recovery")
}

func TestOllamaEmbed_CircuitOpensAndRecoversAfterCooldown(t *testing.T) {
	noEmbedBackoff(t)

	var calls int32
	var unhealthy atomic.Bool
	unhealthy.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&calls, 1)
		if unhealthy.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_ = encodeTestEmbedding(w, Dimension)
	}))
	defer srv.Close()

	client := NewClient(srv.URL, "nomic-embed-text")
	now := time.Unix(200, 0)
	client.circuit.now = func() time.Time { return now }
	client.circuit.cooldown = 10 * time.Second

	_, err := client.Embed(context.Background(), "first")
	require.ErrorIs(t, err, ErrProviderUnavailable)
	assert.Equal(t, int32(3), atomic.LoadInt32(&calls),
		"one operation may exhaust its own retry budget before opening the circuit")

	_, err = client.Embed(context.Background(), "second")
	require.ErrorIs(t, err, ErrProviderUnavailable)
	assert.Equal(t, int32(3), atomic.LoadInt32(&calls),
		"an open circuit must fail fast without another provider request")

	err = client.Ping(context.Background())
	require.ErrorIs(t, err, ErrProviderUnavailable)
	assert.Equal(t, int32(3), atomic.LoadInt32(&calls),
		"health checks must not hammer an already-open provider circuit")

	now = now.Add(11 * time.Second)
	unhealthy.Store(false)
	emb, err := client.Embed(context.Background(), "probe")
	require.NoError(t, err)
	assert.Len(t, emb, Dimension)
	assert.Equal(t, int32(4), atomic.LoadInt32(&calls))

	_, err = client.Embed(context.Background(), "third")
	require.NoError(t, err)
	assert.Equal(t, int32(5), atomic.LoadInt32(&calls))
}

func TestOllamaEmbed_TimeoutOpensCircuit(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		select {
		case <-r.Context().Done():
		case <-time.After(200 * time.Millisecond):
		}
	}))
	defer srv.Close()

	client := NewClient(srv.URL, "nomic-embed-text")
	client.httpClient.Timeout = 40 * time.Millisecond
	now := time.Unix(300, 0)
	client.circuit.now = func() time.Time { return now }

	_, err := client.Embed(context.Background(), "hang")
	require.ErrorIs(t, err, ErrProviderUnavailable)
	assert.Equal(t, int32(1), atomic.LoadInt32(&calls),
		"a timeout is not retried inside the client")

	_, err = client.Embed(context.Background(), "second")
	require.ErrorIs(t, err, ErrProviderUnavailable)
	assert.Equal(t, int32(1), atomic.LoadInt32(&calls),
		"the next caller should fail fast while the circuit is open")
}

func TestOllamaEmbed_TimeoutThroughCachedProviderOpensCircuit(t *testing.T) {
	t.Setenv("SAGE_EMBEDDING_TIMEOUT", "40ms")
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		select {
		case <-r.Context().Done():
		case <-time.After(200 * time.Millisecond):
		}
	}))
	defer srv.Close()

	base := NewClient(srv.URL, "nomic-embed-text")
	now := time.Unix(350, 0)
	base.circuit.now = func() time.Time { return now }
	base.circuit.cooldown = time.Minute
	cached := NewDefaultCachedProvider(base)

	_, err := cached.Embed(context.Background(), "hang")
	require.ErrorIs(t, err, ErrProviderUnavailable)
	assert.Equal(t, int32(1), atomic.LoadInt32(&calls))

	_, err = cached.Embed(context.Background(), "second")
	require.ErrorIs(t, err, ErrProviderUnavailable)
	assert.Equal(t, int32(1), atomic.LoadInt32(&calls),
		"the cached wrapper's internal timeout must still open the provider circuit")
}

func TestOllamaLimitHoldsUntilSharedWorkFinishes(t *testing.T) {
	t.Setenv("SAGE_OLLAMA_MAX_IN_FLIGHT", "1")
	t.Setenv("SAGE_EMBEDDING_TIMEOUT", "15s")
	started, unblock := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(unblock) })
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			close(started)
			<-unblock
		}
		_ = encodeTestEmbedding(w, 3)
	}))
	defer srv.Close()
	defer release()

	provider := NewDefaultCachedProvider(NewClientWithDimension(srv.URL, "fixture", 3))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	waiter, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		_, err := provider.Embed(waiter, "still running")
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first request did not reach the fixture")
	}
	stop()
	require.ErrorIs(t, <-done, context.Canceled)

	// Both scalar and batch traffic must respect the same capacity, even
	// though the caller that started the shared work has already left.
	_, err := EmbedMany(ctx, provider, []string{"one", "two"})
	require.ErrorIs(t, err, ErrProviderBusy)
	require.ErrorIs(t, err, ErrProviderUnavailable)
	_, err = provider.Embed(ctx, "another")
	require.ErrorIs(t, err, ErrProviderBusy)
	require.EqualValues(t, 1, requests.Load())

	release()
	require.Eventually(t, func() bool {
		_, err := provider.Embed(ctx, "another")
		return err == nil
	}, 2*time.Second, 10*time.Millisecond, "local saturation must not trigger the outage cooldown")
	require.EqualValues(t, 2, requests.Load())
}

func TestOllamaOptionalWriteLeavesCapacityForRequiredEmbedding(t *testing.T) {
	t.Setenv("SAGE_OLLAMA_MAX_IN_FLIGHT", "2")
	t.Setenv("SAGE_EMBEDDING_SUBMIT_TIMEOUT", "100ms")
	t.Setenv("SAGE_EMBEDDING_TIMEOUT", "15s")
	release := make(chan struct{})
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		var req embedRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		if req.Input == "slow write" {
			<-release
		}
		_ = encodeTestEmbedding(w, 3)
	}))
	defer srv.Close()
	defer close(release)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	provider := NewDefaultCachedProvider(NewClientWithDimension(srv.URL, "fixture", 3))
	_, err := EmbedForWrite(ctx, provider, "slow write")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	_, err = EmbedForWrite(ctx, provider, "next write")
	require.ErrorIs(t, err, ErrProviderBusy)
	v, err := provider.Embed(ctx, "explicit lookup")
	require.NoError(t, err)
	require.Len(t, v, 3)
	require.EqualValues(t, 2, requests.Load())
}

func TestOllamaEmbed_ClientErrorDoesNotOpenCircuit(t *testing.T) {
	noEmbedBackoff(t)

	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	client := NewClient(srv.URL, "nomic-embed-text")
	for i := 0; i < 2; i++ {
		_, err := client.Embed(context.Background(), "bad request")
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrProviderUnavailable)
	}
	assert.Equal(t, int32(2), atomic.LoadInt32(&calls),
		"a provider 4xx proves the service is reachable and must not open the circuit")
}

func TestOpenAICompatibleEmbed_ProviderFailureOpensCircuit(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	client := NewOpenAICompatibleClient(srv.URL, "model", "", 3)
	now := time.Unix(400, 0)
	client.circuit.now = func() time.Time { return now }

	_, err := client.Embed(context.Background(), "first")
	require.ErrorIs(t, err, ErrProviderUnavailable)
	assert.Equal(t, int32(1), atomic.LoadInt32(&calls))

	_, err = client.Embed(context.Background(), "second")
	require.ErrorIs(t, err, ErrProviderUnavailable)
	assert.Equal(t, int32(1), atomic.LoadInt32(&calls))
}

func encodeTestEmbedding(w http.ResponseWriter, dimension int) error {
	w.Header().Set("Content-Type", "application/json")
	return json.NewEncoder(w).Encode(embedResponse{
		Embeddings: [][]float64{make([]float64, dimension)},
	})
}
