package embedding

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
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

	require.NoError(t, circuit.before())
	circuit.settle(fmt.Errorf("%w: upstream down", ErrProviderUnavailable))
	require.ErrorIs(t, circuit.before(), ErrProviderUnavailable)

	now = now.Add(time.Minute + time.Second)
	require.NoError(t, circuit.before(), "cooldown should admit one half-open probe")
	require.ErrorIs(t, circuit.before(), ErrProviderUnavailable,
		"a second caller must not pile onto the in-flight probe")
	circuit.settle(nil)
	require.NoError(t, circuit.before(), "a successful probe should close the circuit")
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
