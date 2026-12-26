package rest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/l33tdawg/sage/internal/embedding"
	"github.com/l33tdawg/sage/internal/store"
)

const (
	embeddingRepairInterval     = 30 * time.Second
	embeddingRepairPageSize     = 100
	embeddingRepairBatchSize    = 8
	embeddingErrorRetryInterval = 5 * time.Minute
	embeddingRepairLeaseKey     = int64(0x5341474552455041) // "SAGEREPA"
)

// embeddingRepairLeaser is implemented by shared stores (PostgreSQL) so
// multiple amid replicas never run the same repair pass concurrently.
type embeddingRepairLeaser interface {
	TryAcquireEmbeddingRepairLease(ctx context.Context, key int64) (release func(), acquired bool, err error)
}

// StartEmbeddingRepair continuously repairs vectorless or stale-space rows for
// REST-only deployments such as amid. CEREBRUM has its own lifecycle-bound job;
// amid otherwise has no dashboard process to heal an observation committed
// while its embedder was temporarily unavailable.
func (s *Server) StartEmbeddingRepair(ctx context.Context) {
	go func() {
		run := func() {
			repaired, err := s.RepairEmbeddingsOnce(ctx)
			if err != nil {
				s.logger.Warn().Err(err).Msg("embedding repair deferred")
			} else if repaired > 0 {
				s.logger.Info().Int("repaired", repaired).Str("vector_space", embedding.SpaceID(s.embedder)).Msg("embedding repair completed")
			}
		}
		run()
		ticker := time.NewTicker(embeddingRepairInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				run()
			}
		}
	}()
}

// RepairEmbeddingsOnce performs one convergent pass into the server's active
// vector space. It uses bounded batched inputs, holds a shared-store lease, and
// retries errored rows at most once per bounded retry interval. Unreadable or
// empty rows are skipped. Embeddings are off-consensus search-index data.
func (s *Server) RepairEmbeddingsOnce(ctx context.Context) (int, error) {
	if s.embedder == nil {
		return 0, nil
	}
	target := embedding.SpaceID(s.embedder)
	if target == "" {
		return 0, fmt.Errorf("active vector space is unknown")
	}
	releaseLease, acquired, err := s.acquireEmbeddingRepairLease(ctx)
	if err != nil {
		return 0, err
	}
	if !acquired {
		return 0, nil
	}
	defer releaseLease()
	if pinger, ok := s.embedder.(embedding.Pinger); ok {
		if err := pinger.Ping(ctx); err != nil {
			return 0, fmt.Errorf("active embedder unavailable: %w", err)
		}
	} else if !s.embedder.Ready() {
		return 0, fmt.Errorf("active embedder is not ready")
	}
	if err := s.resetEmbeddingErrorsIfDue(ctx); err != nil {
		return 0, err
	}
	repaired := 0
	for {
		items, err := s.store.ListMemoriesForReembed(ctx, target, embeddingRepairPageSize)
		if err != nil {
			return repaired, fmt.Errorf("list memories for re-embed: %w", err)
		}
		if len(items) == 0 {
			return repaired, nil
		}
		readable := make([]store.ReembedItem, 0, len(items))
		for _, item := range items {
			if !item.Decryptable || strings.TrimSpace(item.Content) == "" {
				if err := s.store.MarkMemoryEmbeddingSkipped(ctx, item.MemoryID); err != nil {
					return repaired, fmt.Errorf("mark memory %s skipped: %w", item.MemoryID, err)
				}
				continue
			}
			readable = append(readable, item)
		}
		for start := 0; start < len(readable); start += embeddingRepairBatchSize {
			end := min(start+embeddingRepairBatchSize, len(readable))
			count, repairErr := s.repairEmbeddingBatch(ctx, target, readable[start:end])
			repaired += count
			if repairErr != nil {
				return repaired, repairErr
			}
		}
	}
}

func (s *Server) acquireEmbeddingRepairLease(ctx context.Context) (func(), bool, error) {
	leaser, ok := s.store.(embeddingRepairLeaser)
	if !ok {
		return func() {}, true, nil
	}
	release, acquired, err := leaser.TryAcquireEmbeddingRepairLease(ctx, embeddingRepairLeaseKey)
	if err != nil {
		return nil, false, fmt.Errorf("acquire embedding repair lease: %w", err)
	}
	if !acquired || release == nil {
		return func() {}, acquired, nil
	}
	return release, true, nil
}

// resetEmbeddingErrorsIfDue lets transient failures retry without turning each
// 30-second ticker pass into a reset-and-timeout loop.
func (s *Server) resetEmbeddingErrorsIfDue(ctx context.Context) error {
	now := time.Now()
	s.embeddingRepairMu.Lock()
	if !s.lastEmbeddingErrorReset.IsZero() &&
		now.Sub(s.lastEmbeddingErrorReset) < embeddingErrorRetryInterval {
		s.embeddingRepairMu.Unlock()
		return nil
	}
	s.lastEmbeddingErrorReset = now
	s.embeddingRepairMu.Unlock()

	if _, err := s.store.ResetErroredEmbeddings(ctx); err != nil {
		s.embeddingRepairMu.Lock()
		s.lastEmbeddingErrorReset = time.Time{}
		s.embeddingRepairMu.Unlock()
		return fmt.Errorf("reset errored embeddings: %w", err)
	}
	return nil
}

func (s *Server) repairEmbeddingBatch(ctx context.Context, target string, items []store.ReembedItem) (int, error) {
	if batch, ok := s.embedder.(embedding.BatchProvider); ok && len(items) > 1 {
		texts := make([]string, len(items))
		for i, item := range items {
			texts[i] = embedding.BoundInput(item.Content)
		}
		vectors, err := batch.EmbedBatch(ctx, texts)
		// Local capacity was full. No input failed, so keep the entire batch
		// eligible for the next pass instead of delaying it as a row error.
		if errors.Is(err, embedding.ErrProviderBusy) {
			return 0, err
		}
		if err == nil && len(vectors) == len(items) {
			repaired := 0
			for i, item := range items {
				if len(vectors[i]) == 0 {
					if markErr := s.store.MarkMemoryEmbeddingError(ctx, item.MemoryID); markErr != nil {
						return repaired, fmt.Errorf("mark memory %s errored: %w", item.MemoryID, markErr)
					}
					continue
				}
				if updateErr := s.store.UpdateMemoryEmbedding(ctx, item.MemoryID, vectors[i], target); updateErr != nil {
					return repaired, fmt.Errorf("update memory %s embedding: %w", item.MemoryID, updateErr)
				}
				repaired++
			}
			return repaired, nil
		}
		if err != nil && embeddingRepairMustAbort(ctx, err) {
			if markErr := s.store.MarkMemoryEmbeddingError(ctx, items[0].MemoryID); markErr != nil {
				return 0, fmt.Errorf("mark memory %s errored: %w", items[0].MemoryID, markErr)
			}
			return 0, fmt.Errorf("active embedder unavailable: %w", err)
		}
		// A malformed batch or one poisoned input falls through to per-item
		// isolation so it cannot discard every otherwise-embeddable memory.
	}
	repaired := 0
	for _, item := range items {
		vector, err := s.embedder.Embed(ctx, embedding.BoundInput(item.Content))
		if errors.Is(err, embedding.ErrProviderBusy) {
			return repaired, err
		}
		if err != nil || len(vector) == 0 {
			if markErr := s.store.MarkMemoryEmbeddingError(ctx, item.MemoryID); markErr != nil {
				return repaired, fmt.Errorf("mark memory %s errored: %w", item.MemoryID, markErr)
			}
			if err != nil && embeddingRepairMustAbort(ctx, err) {
				return repaired, fmt.Errorf("active embedder unavailable: %w", err)
			}
			continue
		}
		if updateErr := s.store.UpdateMemoryEmbedding(ctx, item.MemoryID, vector, target); updateErr != nil {
			return repaired, fmt.Errorf("update memory %s embedding: %w", item.MemoryID, updateErr)
		}
		repaired++
	}
	return repaired, nil
}

func embeddingRepairMustAbort(ctx context.Context, err error) bool {
	return ctx.Err() != nil ||
		embedding.IsProviderUnavailable(err) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}
