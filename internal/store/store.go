package store

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/vault"
)

// CandidateFilterScanBudget bounds authorization work for one ranked recall.
// A caller can legitimately own only a sparse tail of a large result stream;
// without a ceiling, repeatedly asking for that tail turns live Badger policy
// checks into an authenticated CPU/DB denial of service. The REST layer maps
// ErrCandidateFilterScanBudgetExceeded to an actionable "narrow the query"
// response instead of returning a misleading partial recall.
const CandidateFilterScanBudget = 8192

var ErrCandidateFilterScanBudgetExceeded = errors.New(
	"authorization candidate scan budget exceeded",
)

// ValidationVote represents a validator's vote on a memory.
type ValidationVote struct {
	ID           int64     `json:"id"`
	MemoryID     string    `json:"memory_id"`
	ValidatorID  string    `json:"validator_id"`
	Decision     string    `json:"decision"` // accept, reject, abstain
	Rationale    string    `json:"rationale,omitempty"`
	WeightAtVote float64   `json:"weight_at_vote"`
	BlockHeight  int64     `json:"block_height"`
	CreatedAt    time.Time `json:"created_at"`
}

// ChallengeEntry represents a challenge against a memory.
type ChallengeEntry struct {
	ID           int64     `json:"id"`
	MemoryID     string    `json:"memory_id"`
	ChallengerID string    `json:"challenger_id"`
	Reason       string    `json:"reason"`
	Evidence     string    `json:"evidence,omitempty"`
	BlockHeight  int64     `json:"block_height"`
	CreatedAt    time.Time `json:"created_at"`
}

// Corroboration represents a corroboration of a memory.
type Corroboration struct {
	ID        int64     `json:"id"`
	MemoryID  string    `json:"memory_id"`
	AgentID   string    `json:"agent_id"`
	Evidence  string    `json:"evidence,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// ValidatorScore represents a validator's PoE score state.
type ValidatorScore struct {
	ValidatorID   string     `json:"validator_id"`
	WeightedSum   float64    `json:"weighted_sum"`
	WeightDenom   float64    `json:"weight_denom"`
	VoteCount     int64      `json:"vote_count"`
	ExpertiseVec  []float64  `json:"expertise_vec"`
	LastActiveTS  *time.Time `json:"last_active_ts"`
	CurrentWeight float64    `json:"current_weight"`
	UpdatedAt     time.Time  `json:"updated_at"`
}

// EpochScore represents a validator's score at a specific epoch.
type EpochScore struct {
	EpochNum         int64   `json:"epoch_num"`
	BlockHeight      int64   `json:"block_height"`
	ValidatorID      string  `json:"validator_id"`
	Accuracy         float64 `json:"accuracy"`
	DomainScore      float64 `json:"domain_score"`
	RecencyScore     float64 `json:"recency_score"`
	CorrScore        float64 `json:"corr_score"`
	RawWeight        float64 `json:"raw_weight"`
	CappedWeight     float64 `json:"capped_weight"`
	NormalizedWeight float64 `json:"normalized_weight"`
}

// RankedTextPage is internal dashboard paging state. Offset counts raw
// ranked candidates; Next is zero at exhaustion. Never reuse it across queries.
type RankedTextPage struct {
	Offset int
	Next   int
}

// QueryOptions defines parameters for similarity queries.
type QueryOptions struct {
	// Direct peer lookups must not offer another network's synchronized
	// copies, including admissions still awaiting reconciliation.
	LocalOriginalsOnly bool `json:"-"`
	// Dashboard-only SearchByText controls. The exact author filter is
	// additional to (never a replacement for) the caller's visibility scope.
	TextAuthor string          `json:"-"`
	TextPage   *RankedTextPage `json:"-"`
	DomainTag  string          `json:"domain_tag,omitempty"`
	Provider   string          `json:"provider,omitempty"`
	// ExcludeDomainPrefixes hides implementation-owned namespaces from
	// presentation-layer queries without deleting or deprecating their records.
	// It is intentionally opt-in: consensus, audit, backup, and ordinary REST/MCP
	// recall retain the complete ledger unless their caller explicitly asks for
	// a filtered view.
	ExcludeDomainPrefixes []string `json:"-"`
	// VectorProvider restricts cosine/distance candidates to the vector space
	// that produced the query embedding. Empty preserves legacy/internal callers;
	// live REST recall always sets it from the node's active embedder.
	VectorProvider string  `json:"-"`
	MinConfidence  float64 `json:"min_confidence,omitempty"` // stored-column floor (SQL, undecayed) — legacy; recall paths use DecayFloor
	StatusFilter   string  `json:"status_filter,omitempty"`
	// IncludeDisputed, when true AND StatusFilter=="committed", widens the status
	// predicate to `status IN ('committed','challenged')` so app-v17 two-phase-
	// disputed-but-LIVE memories remain recallable (flagged disputed at the
	// serialize layer). OPT-IN and read-only: only the REST recall handlers set it,
	// so every other caller's "committed" filter still means strictly committed —
	// committed rows are returned byte-for-byte as before. Off-chain only; never a
	// consensus input.
	IncludeDisputed bool `json:"-"`
	// ExcludeTainted requires stable mirror and canonical revisions through
	// selection and disclosure; one freshness observation is insufficient.
	ExcludeTainted bool   `json:"-"`
	TopK           int    `json:"top_k"`
	Cursor         string `json:"cursor,omitempty"`
	// RerankTopK, when > 0 and below TopK, is the result count the caller will
	// actually keep. SearchHybrid sizes the reranker's candidate pool from it
	// instead of TopK, so an authorization over-fetch (app-v23 recall scans to
	// the disclosure limit, then trims) does not widen the cross-encoder pass.
	// Rows past the reranked head keep their fused order. Zero keeps TopK.
	RerankTopK int `json:"-"`
	// DecayFloor, when > 0, drops records whose task-aware DECAYED confidence
	// (memory.ComputeConfidenceForRecord — time decay + corroboration boost, open
	// tasks exempt) is below the floor. Unlike MinConfidence it is applied in Go
	// over the full candidate set BEFORE the top-K trim, so top_k is filled with
	// qualifying records and corroboration-boosted memories are not starved. It is
	// OPT-IN and read-only: only REST/federation recall sets it, so consensus tx
	// execution (which never sets it) invokes no wall-clock read and stays
	// deterministic. DecayNow pins the evaluation instant so a caller can keep the
	// serialized confidence exactly consistent with the filter decision.
	DecayFloor float64   `json:"-"`
	DecayNow   time.Time `json:"-"`
	// DecayFloorDropped, when non-nil, receives the number of candidates the
	// decayed-confidence floor REMOVED, summed across every page the store
	// scanned for this query.
	//
	// The floor is a silent filter: without this count the caller cannot tell
	// "nothing matched" from "matching records were filtered out", which is the
	// difference between a memory that was never written and one that exists but
	// sits below the operator's confidence threshold. Callers that serialize a
	// recall response are expected to pass a sink and disclose it; consensus
	// paths leave it nil and are unaffected.
	DecayFloorDropped *int `json:"-"`
	// CandidateFilter is a trusted, read-only admission hook used by app-v23
	// recall to apply live authorization before TopK is consumed. Stores must
	// preserve rank order, continue scanning until TopK admitted records are
	// found or the ranked stream is exhausted, and propagate filter errors.
	// CandidateBatchFilter has the same contract for one ranked page at a time;
	// callers that can validate a page in one immutable policy snapshot should
	// prefer it over opening one policy transaction per record. When both are set,
	// the batch filter runs first and CandidateFilter refines its output.
	// REST re-checks disclosure before serialization to close authorization
	// races. Neither hook is accepted from JSON or used by consensus.
	CandidateFilter      func(*memory.MemoryRecord) (bool, error)                     `json:"-"`
	CandidateBatchFilter func([]*memory.MemoryRecord) ([]*memory.MemoryRecord, error) `json:"-"`
	SubmittingAgents     []string                                                     `json:"submitting_agents,omitempty"` // RBAC: restrict to these agent IDs
	Tags                 []string                                                     `json:"tags,omitempty"`              // any-match filter on user-defined tags
	NotTags              []string                                                     `json:"not_tags,omitempty"`          // exclude memories carrying any of these tags
	CreatedFrom          string                                                       `json:"created_from,omitempty"`      // ISO-8601 lower bound on created_at (inclusive)
	CreatedTo            string                                                       `json:"created_to,omitempty"`        // ISO-8601 upper bound on created_at (inclusive)
}

// decayFilterScanCap bounds how many rank/distance-ordered candidates a
// SQL-LIMIT-trimmed recall (SearchByText, PostgresStore.QuerySimilar) scans when a
// DecayFloor is active. The decayed floor cannot be expressed in SQL, so the method
// over-fetches this many top-ranked rows, filters them in Go, and trims to top_k —
// generous enough that qualifying records are effectively never missed, bounded so
// a pathological query can't scan the whole corpus. (SQLite QuerySimilar already
// scans every candidate, so it needs no cap.)
const decayFilterScanCap = 1000

// applyCandidateFilter applies a trusted recall admission hook without changing
// rank order. A nil hook preserves historical store behavior exactly.
func applyCandidateFilter(
	recs []*memory.MemoryRecord,
	filter func(*memory.MemoryRecord) (bool, error),
) ([]*memory.MemoryRecord, error) {
	if filter == nil {
		return recs, nil
	}
	out := recs[:0]
	for _, rec := range recs {
		allowed, err := filter(rec)
		if err != nil {
			return nil, err
		}
		if allowed {
			out = append(out, rec)
		}
	}
	return out, nil
}

func applyCandidateFilters(
	recs []*memory.MemoryRecord,
	batchFilter func([]*memory.MemoryRecord) ([]*memory.MemoryRecord, error),
	filter func(*memory.MemoryRecord) (bool, error),
) ([]*memory.MemoryRecord, error) {
	var err error
	if batchFilter != nil {
		recs, err = batchFilter(recs)
		if err != nil {
			return nil, err
		}
	}
	return applyCandidateFilter(recs, filter)
}

// applyCandidateFiltersUpTo is applyCandidateFilters for a fully ranked
// candidate list the caller then trims to limit. The per-record hook runs in
// rank order and stops once limit records are admitted. The hook decides each
// record on its own, so the first limit admitted records are exactly what
// filtering every candidate and trimming would return. The hook's cost (live
// app-v23 disclosure, several Badger reads per record) is then paid for the
// head of the ranking instead of the whole candidate set.
func applyCandidateFiltersUpTo(
	recs []*memory.MemoryRecord,
	batchFilter func([]*memory.MemoryRecord) ([]*memory.MemoryRecord, error),
	filter func(*memory.MemoryRecord) (bool, error),
	limit int,
) ([]*memory.MemoryRecord, error) {
	var err error
	if batchFilter != nil {
		recs, err = batchFilter(recs)
		if err != nil {
			return nil, err
		}
	}
	if filter == nil {
		return recs, nil
	}
	out := recs[:0]
	for _, rec := range recs {
		if len(out) >= limit {
			break
		}
		allowed, err := filter(rec)
		if err != nil {
			return nil, err
		}
		if allowed {
			out = append(out, rec)
		}
	}
	return out, nil
}

// recordIDs extracts the memory IDs from a record slice, order-preserving.
func recordIDs(recs []*memory.MemoryRecord) []string {
	ids := make([]string, len(recs))
	for i, r := range recs {
		ids[i] = r.MemoryID
	}
	return ids
}

// DisputedConfidenceHaircut is the off-chain multiplier applied to an app-v17
// challenged memory during recall. Keeping it in the store package gives the
// admission floor and REST serialization one shared value, so min_confidence can
// never admit a record and then report it below the requested floor. At 0.8 a
// high-confidence fact remains discoverable under the default 0.70 recall floor,
// while the explicit disputed flag and score reduction still down-rank it.
const DisputedConfidenceHaircut = 0.8

// applyDecayFloor drops records whose task-aware decayed confidence
// (memory.ComputeConfidenceForRecord — time decay + corroboration boost, with open
// tasks exempt from decay) is below floor, preserving input order. When
// includeDisputed is true, challenged rows are compared using the same disputed
// haircut REST applies to the serialized confidence_score. counts must map every
// record's ID to its corroboration count (batch-fetched by the caller so the boost
// is included). A zero/negative floor or empty input returns recs unchanged; now
// defaults to time.Now() when zero. The filter runs in place over recs' backing
// array, so callers must use the returned slice. Because it is reached only when a
// caller sets a positive floor (REST/federation recall, never consensus tx paths),
// the wall-clock default never executes during deterministic block execution.
func applyDecayFloor(recs []*memory.MemoryRecord, floor float64, now time.Time, counts map[string]int, includeDisputed bool) ([]*memory.MemoryRecord, int) {
	if floor <= 0 || len(recs) == 0 {
		return recs, 0
	}
	if now.IsZero() {
		now = time.Now()
	}
	out := recs[:0]
	dropped := 0
	for _, r := range recs {
		confidence := memory.ComputeConfidenceForRecord(r, now, counts[r.MemoryID])
		if includeDisputed && r.Status == memory.StatusChallenged {
			confidence *= DisputedConfidenceHaircut
		}
		if confidence >= floor {
			out = append(out, r)
		} else {
			// Counted, never logged with the record itself: the count is what
			// makes the filter visible, and naming a hidden record in a log
			// would leak exactly what the caller was not allowed to see.
			dropped++
		}
	}
	return out, dropped
}

// ListOptions defines parameters for listing memories.
type ListOptions struct {
	DomainTag string
	// ExcludeDomainPrefixes is the list equivalent of QueryOptions'
	// presentation-only namespace filter. Empty preserves the historical
	// complete-ledger behavior.
	ExcludeDomainPrefixes []string
	Tag                   string // filter by user-defined tag
	Provider              string
	Status                string
	SubmittingAgent       string   // filter memories by agent_id (single)
	SubmittingAgents      []string // RBAC: restrict to these agent IDs
	CreatedFrom           string   // ISO-8601 lower bound on created_at (inclusive); "" = no lower bound
	CreatedTo             string   // ISO-8601 upper bound on created_at (inclusive); "" = no upper bound
	Limit                 int
	Offset                int
	Sort                  string // "newest", "oldest", "confidence"
	// StablePaging adds memory_id as the deterministic secondary sort key.
	// App-v23 authorization walks multiple raw pages and enables this flag;
	// historical one-page callers retain their exact ordering.
	StablePaging bool
	// ExcludeTainted has QueryOptions' stable-revision contract; a freshness
	// observation alone does not fence SQL selection or canonical disclosure.
	ExcludeTainted bool
	// SkipTotal avoids the separate COUNT query when a caller is walking
	// additional presentation-only windows and already obtained the total from
	// its first page. The returned total is zero when this is set.
	SkipTotal bool
}

// StoreStats holds aggregate statistics.
type StoreStats struct {
	TotalMemories int            `json:"total_memories"`
	ByDomain      map[string]int `json:"by_domain"`
	ByStatus      map[string]int `json:"by_status"`
	ByAgent       map[string]int `json:"by_agent,omitempty"`
	DBSizeBytes   int64          `json:"db_size_bytes"`
	LastActivity  *time.Time     `json:"last_activity,omitempty"`
}

// TimelineBucket holds aggregated counts for a time period.
type TimelineBucket struct {
	Period string `json:"period"` // ISO date string
	Count  int    `json:"count"`
	Domain string `json:"domain,omitempty"`
}

// TimelinePeriodFormatter preserves each backend's historical public bucket
// representation when app-v23 performs disclosure-filtered aggregation in Go.
// SQLite and PostgreSQL intentionally have different legacy shapes.
type TimelinePeriodFormatter interface {
	FormatTimelinePeriod(at time.Time, bucket string) string
}

// MemoryProjectionPageCursor is the opaque stable position used by the
// optional no-count projection inventory pager. CreatedAt preserves the
// backend's exact chronological cursor representation; MemoryID breaks ties.
// Both fields are empty for the first page and populated together thereafter.
type MemoryProjectionPageCursor struct {
	CreatedAt string
	MemoryID  string
}

// MemoryProjectionPageStore is an optional serving-projection capability used
// by complete CEREBRUM audits and sealed exports. Unlike ListMemories it never
// executes a COUNT(*) and never uses OFFSET: each page starts strictly after
// the supplied (created_at, memory_id) keyset cursor. Implementations must
// return records in ascending created_at/memory_id order and a cursor for the
// final returned row. Third-party stores may omit this interface; callers must
// retain the bounded ListMemories fallback.
type MemoryProjectionPageStore interface {
	ListMemoryProjectionPage(
		ctx context.Context,
		opts ListOptions,
		after MemoryProjectionPageCursor,
		limit int,
	) ([]*memory.MemoryRecord, MemoryProjectionPageCursor, error)
}

// MemoryStore defines the interface for memory storage operations.
type MemoryStore interface {
	InsertMemory(ctx context.Context, record *memory.MemoryRecord) error
	GetMemory(ctx context.Context, memoryID string) (*memory.MemoryRecord, error)
	// UpdateMemoryEmbedding replaces a memory's embedding vector + provider tag
	// (off-chain, local search index — no consensus). Used by re-embedding.
	UpdateMemoryEmbedding(ctx context.Context, memoryID string, emb []float32, provider string) error
	// CountMemoriesByProvider returns memory counts keyed by embedding provider.
	CountMemoriesByProvider(ctx context.Context) (map[string]int, error)

	// DomainSpaceCompleteness reports whether a domain's committed-or-challenged
	// memories are all reachable by semantic recall in activeSpace. It does NO
	// per-record authorization and must be called ONLY for a caller the handler
	// has already proven can see EVERY record in the domain (see
	// callerHasProvenFullDomainVisibility) — then no row it examines can be hidden
	// from the caller, so its answer cannot leak a hidden record's existence or
	// count. It backs an empty recall's index_status:
	//   hasOutside=true  -> at least one committed/challenged row has no vector or
	//                       a foreign vector space (empty recall is NOT absence).
	//   hasOutside=false, established=true  -> every such row is in activeSpace
	//                       (empty recall is genuine absence for this caller).
	// The scan is bounded to `cap` qualifying rows via a partial composite
	// (domain,status,memory_id) index whose predicate contains only committed and
	// challenged rows. A domain with more than `cap` live rows and no out-of-space
	// row found in the bounded prefix returns established=false, so the handler
	// reports "unavailable" rather than scanning unbounded to prove absence.
	DomainSpaceCompleteness(ctx context.Context, domain, activeSpace string, cap int) (hasOutside, established bool, err error)
	// ListMemoriesForReembed returns up to `limit` memories not yet embedded by
	// targetProvider, with decrypted content. This makes provider migration
	// converge without ever treating mixed vector spaces as compatible.
	ListMemoriesForReembed(ctx context.Context, targetProvider string, limit int) ([]ReembedItem, error)
	// MarkMemoryEmbeddingSkipped tags a memory as UNREADABLE (undecryptable/empty)
	// so it leaves the re-embed work set and is a deprecation candidate.
	MarkMemoryEmbeddingSkipped(ctx context.Context, memoryID string) error
	// MarkMemoryEmbeddingError tags a readable memory whose embed failed (retryable);
	// kept distinct from unreadable so it is never deprecated.
	MarkMemoryEmbeddingError(ctx context.Context, memoryID string) error
	// DeprecateUnreadableMemories soft-deprecates all unreadable ('skipped') memories.
	DeprecateUnreadableMemories(ctx context.Context) (int, error)
	// RekeyUnreadableMemories decrypts unreadable memories with an old vault and
	// re-encrypts them under the live vault in place (dryRun counts only).
	RekeyUnreadableMemories(ctx context.Context, oldVault *vault.Vault, dryRun bool) (int, error)
	// ResetErroredEmbeddings clears the 'error' tag back to '' so failed embeds retry.
	ResetErroredEmbeddings(ctx context.Context) (int, error)
	UpdateStatus(ctx context.Context, memoryID string, status memory.MemoryStatus, now time.Time) error
	QuerySimilar(ctx context.Context, embedding []float32, opts QueryOptions) ([]*memory.MemoryRecord, error)
	SearchByText(ctx context.Context, query string, opts QueryOptions) ([]*memory.MemoryRecord, error)
	// SearchHybrid fuses BM25 (SearchByText) and vector (QuerySimilar) results
	// via weighted Reciprocal Rank Fusion. Backends that lack one of the
	// indexes (e.g. PostgresStore without FTS, or any store with a vault that
	// blocks FTS) gracefully degrade to whichever stream is available.
	SearchHybrid(ctx context.Context, query string, embedding []float32, opts QueryOptions) ([]*memory.MemoryRecord, error)
	InsertTriples(ctx context.Context, memoryID string, triples []memory.KnowledgeTriple) error
	InsertVote(ctx context.Context, vote *ValidationVote) error
	GetVotes(ctx context.Context, memoryID string) ([]*ValidationVote, error)
	InsertChallenge(ctx context.Context, challenge *ChallengeEntry) error
	// GetChallengeCounts returns the number of distinct challengers recorded for
	// each memory ID in the off-chain audit projection. These are lifetime audit
	// counts, not an assertion that every row is an open consensus challenge.
	GetChallengeCounts(ctx context.Context, memoryIDs []string) (map[string]int, error)
	InsertCorroboration(ctx context.Context, corr *Corroboration) error
	GetCorroborations(ctx context.Context, memoryID string) ([]*Corroboration, error)
	// GetCorroborationCounts returns the distinct corroborator count for each of
	// memoryIDs in a single batched query (avoids the N+1 of
	// GetCorroborations per memory).
	GetCorroborationCounts(ctx context.Context, memoryIDs []string) (map[string]int, error)
	GetPendingByDomain(ctx context.Context, domainTag string, limit int) ([]*memory.MemoryRecord, error)
	// OldestProposedCreatedAt returns the created_at of the oldest memory still
	// in status='proposed' (ok=false, zero time when nothing is pending). Feeds
	// the sage_proposed_oldest_age_seconds stuck-memory alarm.
	OldestProposedCreatedAt(ctx context.Context) (time.Time, bool, error)
	// ProposedPendingCount returns how many memories are in status='proposed'
	// (sage_proposed_pending_count).
	ProposedPendingCount(ctx context.Context) (int, error)
	ListMemories(ctx context.Context, opts ListOptions) ([]*memory.MemoryRecord, int, error)
	GetStats(ctx context.Context) (*StoreStats, error)
	GetTimeline(ctx context.Context, from, to time.Time, domain string, bucket string) ([]TimelineBucket, error)
	DeleteMemory(ctx context.Context, memoryID string) error
	UpdateDomainTag(ctx context.Context, memoryID string, domain string) error
	UpdateTaskStatus(ctx context.Context, memoryID string, taskStatus memory.TaskStatus) error
	LinkMemories(ctx context.Context, sourceID, targetID, linkType string) error
	GetLinkedMemories(ctx context.Context, memoryID string) ([]memory.MemoryLink, error)
	// GetLinksAmong returns typed links where BOTH endpoints are in memoryIDs,
	// batched into one query (avoids the N+1 of GetLinkedMemories per memory).
	GetLinksAmong(ctx context.Context, memoryIDs []string) ([]memory.MemoryLink, error)
	GetOpenTasks(ctx context.Context, domain string, provider string, assignee string) ([]*memory.MemoryRecord, error)
	GetAllTasks(ctx context.Context, domain string, limit int) ([]*memory.MemoryRecord, error)
	// SetTaskAssignee assigns/claims a task for an agent (empty clears it).
	SetTaskAssignee(ctx context.Context, memoryID, assignee string) error
	// ClaimTask atomically starts an open task iff it is already assigned to the
	// same agent. Unassigned work requires an operator handoff; terminal tasks
	// are rejected.
	ClaimTask(ctx context.Context, memoryID, agentID string) (bool, error)
	// Tags
	SetTags(ctx context.Context, memoryID string, tags []string) error
	GetTags(ctx context.Context, memoryID string) ([]string, error)
	GetTagsBatch(ctx context.Context, memoryIDs []string) (map[string][]string, error)
	ListAllTags(ctx context.Context) ([]TagCount, error)
	ListMemoriesByTag(ctx context.Context, tag string, limit, offset int) ([]*memory.MemoryRecord, int, error)
	// FindByContentHash reports whether a DIFFERENT memory (memory_id !=
	// excludeMemoryID, which may be empty) that has left status='proposed'
	// already carries this content hash. The candidate's own row never matches
	// itself, and content that was already rejected or deprecated stays
	// unsubmittable (sticky rejection). Other still-proposed rows are
	// deliberately NOT duplicates: two concurrent identical submissions must
	// not reject each other and leave the content with no surviving row.
	FindByContentHash(ctx context.Context, contentHash, excludeMemoryID string) (bool, error)
	// RepairSelfDupRejected resurrects memories wrongly deprecated by the voter
	// dedup self-match bug: deprecated memories whose only recorded vote is selfID
	// rejecting as "duplicate content" flip back to proposed (after flipChain
	// succeeds for the matching chain-state write) so the fixed voter can re-vote
	// them. Single-node repair — multi-node backends may no-op.
	RepairSelfDupRejected(ctx context.Context, selfID string, flipChain func(memoryID string) error) (int, error)
	Close() error
}

// PendingMemoryPageStore and OpenTaskPageStore are additive paging extensions.
// REST app-v23 uses them to apply live disclosure before consuming a visible
// page limit. Keeping them separate from MemoryStore preserves compatibility
// with third-party and test stores built against the historical interface.
type PendingMemoryPageStore interface {
	GetPendingByDomainPage(
		ctx context.Context,
		domainTag string,
		limit, offset int,
	) ([]*memory.MemoryRecord, error)
}

type OpenTaskPageStore interface {
	GetOpenTasksPage(
		ctx context.Context,
		domain, provider, assignee string,
		limit, offset int,
	) ([]*memory.MemoryRecord, error)
}

// EvidenceProjectionCompletenessReader is the additive read-side extension
// used by REST/federation. Keeping it separate from recovery mutation methods
// lets older/custom stores expose provenance without implementing recovery.
type EvidenceProjectionCompletenessReader interface {
	GetEvidenceProjectionCompleteness(ctx context.Context, memoryIDs []string) (map[string]bool, error)
}

// EvidenceProjectionCompletenessStore is the optional production recovery
// extension. A missing marker is deliberately interpreted as complete so
// existing native projections remain backward compatible. Recovery paths write
// a durable incomplete marker when a previously absent SQL memory row means
// canonical Badger evidence can only rebuild a lower bound of the historical
// audit (for example pre-app-v21 challenges). Ordinary corroboration/challenge
// projection writes must never clear it.
type EvidenceProjectionCompletenessStore interface {
	EvidenceProjectionCompletenessReader
	// HasMemoryProjection reports whether the SQL memory row already exists.
	// Recovery checks this inside the same transaction as InsertMemory so an
	// ordinary startup rebuild cannot mislabel a healthy native projection.
	HasMemoryProjection(ctx context.Context, memoryID string) (bool, error)
	MarkEvidenceProjectionIncomplete(ctx context.Context, memoryID string) error
}

// EvidenceProjectionCompleteness returns per-memory completeness, defaulting to
// true for stores that predate or intentionally do not implement provenance.
// Production SQLite/Postgres stores implement the optional extension above.
func EvidenceProjectionCompleteness(ctx context.Context, candidate any, memoryIDs []string) (map[string]bool, error) {
	complete := make(map[string]bool, len(memoryIDs))
	for _, memoryID := range memoryIDs {
		complete[memoryID] = true
	}
	provenance, ok := candidate.(EvidenceProjectionCompletenessReader)
	if !ok {
		return complete, nil
	}
	return provenance.GetEvidenceProjectionCompleteness(ctx, memoryIDs)
}

// TagCount represents a tag and how many memories use it.
type TagCount struct {
	Tag   string `json:"tag"`
	Count int    `json:"count"`
}

// ValidatorScoreStore defines the interface for validator score storage.
type ValidatorScoreStore interface {
	GetScore(ctx context.Context, validatorID string) (*ValidatorScore, error)
	UpdateScore(ctx context.Context, score *ValidatorScore) error
	GetAllScores(ctx context.Context) ([]*ValidatorScore, error)
	InsertEpochScore(ctx context.Context, epoch *EpochScore) error
}

// AccessGrantEntry represents a domain access grant.
type AccessGrantEntry struct {
	Domain        string     `json:"domain"`
	GranteeID     string     `json:"grantee_id"`
	GranterID     string     `json:"granter_id"`
	Level         uint8      `json:"access_level"`
	ExpiresAt     *time.Time `json:"expires_at,omitempty"`
	CreatedHeight int64      `json:"created_height"`
	CreatedAt     time.Time  `json:"created_at"`
	RevokedAt     *time.Time `json:"revoked_at,omitempty"`
}

// AccessRequestEntry represents a pending access request.
type AccessRequestEntry struct {
	RequestID      string    `json:"request_id"`
	RequesterID    string    `json:"requester_id"`
	TargetDomain   string    `json:"target_domain"`
	Justification  string    `json:"justification,omitempty"`
	Status         string    `json:"status"`
	CreatedHeight  int64     `json:"created_height"`
	ResolvedHeight *int64    `json:"resolved_height,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
}

// AccessLogEntry represents an audit log entry for domain access.
type AccessLogEntry struct {
	AgentID     string    `json:"agent_id"`
	Domain      string    `json:"domain"`
	Action      string    `json:"action"`
	MemoryIDs   []string  `json:"memory_ids,omitempty"`
	BlockHeight int64     `json:"block_height"`
	CreatedAt   time.Time `json:"created_at"`
}

// DomainEntry represents a registered domain in the federation.
type DomainEntry struct {
	DomainName    string    `json:"domain_name"`
	OwnerAgentID  string    `json:"owner_agent_id"`
	ParentDomain  string    `json:"parent_domain,omitempty"`
	Description   string    `json:"description,omitempty"`
	CreatedHeight int64     `json:"created_height"`
	CreatedAt     time.Time `json:"created_at"`
}

// AccessStore defines the interface for federation access control storage.
type AccessStore interface {
	InsertAccessGrant(ctx context.Context, grant *AccessGrantEntry) error
	GetActiveGrants(ctx context.Context, agentID string) ([]*AccessGrantEntry, error)
	RevokeGrant(ctx context.Context, domain, granteeID string, height int64) error
	InsertAccessRequest(ctx context.Context, req *AccessRequestEntry) error
	UpdateAccessRequestStatus(ctx context.Context, requestID, status string, height int64) error
	InsertAccessLog(ctx context.Context, log *AccessLogEntry) error
	InsertDomain(ctx context.Context, domain *DomainEntry) error
	GetDomain(ctx context.Context, name string) (*DomainEntry, error)
}

// BoundedAccessGrantReader is an optional serving-projection capability for
// latency-sensitive caller hints. The consensus store remains authoritative;
// callers must re-authorize every returned candidate before disclosure.
type BoundedAccessGrantReader interface {
	GetActiveGrantsBounded(ctx context.Context, agentID string, limit int) ([]*AccessGrantEntry, error)
}

// BoundedAgentDomainReader is an optional serving-projection capability for
// callers that need only a finite domain candidate set rather than a complete
// historical inventory.
type BoundedAgentDomainReader interface {
	ListAgentDomainsBounded(ctx context.Context, agentID string, limit int) ([]string, error)
}

// ClearanceLevel mirrors tx.ClearanceLevel for store use.
type ClearanceLevel uint8

const (
	ClearancePublic       ClearanceLevel = 0
	ClearanceInternal     ClearanceLevel = 1
	ClearanceConfidential ClearanceLevel = 2
	ClearanceSecret       ClearanceLevel = 3
	ClearanceTopSecret    ClearanceLevel = 4
)

// OrgEntry represents a registered organization.
type OrgEntry struct {
	OrgID         string    `json:"org_id"`
	Name          string    `json:"name"`
	Description   string    `json:"description,omitempty"`
	AdminAgentID  string    `json:"admin_agent_id"`
	CreatedHeight int64     `json:"created_height"`
	CreatedAt     time.Time `json:"created_at"`
}

// OrgMemberEntry represents a member within an organization.
type OrgMemberEntry struct {
	OrgID         string         `json:"org_id"`
	AgentID       string         `json:"agent_id"`
	Clearance     ClearanceLevel `json:"clearance"`
	Role          string         `json:"role"` // admin, member, observer
	CreatedHeight int64          `json:"created_height"`
	CreatedAt     time.Time      `json:"created_at"`
	RemovedAt     *time.Time     `json:"removed_at,omitempty"`
}

// FederationEntry represents a federation agreement between two organizations.
type FederationEntry struct {
	FederationID     string         `json:"federation_id"`
	ProposerOrgID    string         `json:"proposer_org_id"`
	TargetOrgID      string         `json:"target_org_id"`
	AllowedDomains   []string       `json:"allowed_domains"`
	AllowedDepts     []string       `json:"allowed_depts,omitempty"` // Department-level federation scope
	MaxClearance     ClearanceLevel `json:"max_clearance"`
	ExpiresAt        *time.Time     `json:"expires_at,omitempty"`
	RequiresApproval bool           `json:"requires_approval"`
	Status           string         `json:"status"` // proposed, active, revoked
	CreatedHeight    int64          `json:"created_height"`
	ApprovedHeight   *int64         `json:"approved_height,omitempty"`
	CreatedAt        time.Time      `json:"created_at"`
	RevokedAt        *time.Time     `json:"revoked_at,omitempty"`
}

// DeptEntry represents a department within an organization.
type DeptEntry struct {
	OrgID         string    `json:"org_id"`
	DeptID        string    `json:"dept_id"`
	DeptName      string    `json:"dept_name"`
	Description   string    `json:"description,omitempty"`
	ParentDept    string    `json:"parent_dept,omitempty"`
	CreatedHeight int64     `json:"created_height"`
	CreatedAt     time.Time `json:"created_at"`
}

// DeptMemberEntry represents a member within a department.
type DeptMemberEntry struct {
	OrgID         string         `json:"org_id"`
	DeptID        string         `json:"dept_id"`
	AgentID       string         `json:"agent_id"`
	Clearance     ClearanceLevel `json:"clearance"`
	Role          string         `json:"role"` // admin, member, observer
	CreatedHeight int64          `json:"created_height"`
	CreatedAt     time.Time      `json:"created_at"`
	RemovedAt     *time.Time     `json:"removed_at,omitempty"`
}

// AgentEntry represents a network agent (validator/peer node).
type AgentEntry struct {
	AgentID               string            `json:"agent_id"`
	Name                  string            `json:"name"`
	RegisteredName        string            `json:"registered_name,omitempty"` // Immutable name from initial registration
	Role                  string            `json:"role"`
	Avatar                string            `json:"avatar,omitempty"`
	BootBio               string            `json:"boot_bio,omitempty"`
	ValidatorPubkey       string            `json:"validator_pubkey,omitempty"`
	NodeID                string            `json:"node_id,omitempty"`
	P2PAddress            string            `json:"p2p_address,omitempty"`
	Status                string            `json:"status"`
	Clearance             int               `json:"clearance"`
	OrgID                 string            `json:"org_id,omitempty"`
	DeptID                string            `json:"dept_id,omitempty"`
	DomainAccess          string            `json:"domain_access,omitempty"`
	BundlePath            string            `json:"bundle_path,omitempty"`
	FirstSeen             *time.Time        `json:"first_seen,omitempty"`
	LastSeen              *time.Time        `json:"last_seen,omitempty"`
	CreatedAt             time.Time         `json:"created_at"`
	RemovedAt             *time.Time        `json:"removed_at,omitempty"`
	OnChainHeight         int64             `json:"on_chain_height,omitempty"` // Block height where registered (0 = legacy)
	VisibleAgents         string            `json:"visible_agents,omitempty"`  // JSON array of agent IDs ("*" = all)
	Capabilities          AgentCapabilities `json:"capabilities,omitempty"`    // On-chain app-v22 capability mask
	Provider              string            `json:"provider,omitempty"`        // "claude-code", "chatgpt", etc.
	MemoryCount           int               `json:"memory_count,omitempty"`
	LastCommittedMemoryAt *time.Time        `json:"last_committed_memory_at,omitempty"`
	ClaimToken            string            `json:"claim_token,omitempty"`      // One-time token for CLI agent install
	ClaimExpiresAt        *time.Time        `json:"claim_expires_at,omitempty"` // When the claim token expires
}

const (
	maxAgentNameLookupResults    = 20
	maxAgentNameLookupCandidates = 160
)

// normalizeAgentNameLookup keeps the SQLite and Postgres recipient finders on
// one bounded literal-substring contract. The escaped exact value is also safe
// to use as a LIKE/ILIKE operand when ranking exact field matches.
func normalizeAgentNameLookup(query string, limit, maxLimit int) (exact, pattern string, boundedLimit int, ok bool) {
	if limit <= 0 {
		return "", "", 0, false
	}
	query = strings.TrimSpace(query)
	if query == "" {
		return "", "", 0, false
	}
	if maxLimit > 0 && limit > maxLimit {
		limit = maxLimit
	}
	exact = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(foldASCIILower(query))
	return exact, "%" + exact + "%", limit, true
}

func foldASCIILower(value string) string {
	folded := []byte(value)
	for i, char := range folded {
		if char >= 'A' && char <= 'Z' {
			folded[i] = char + ('a' - 'A')
		}
	}
	return string(folded)
}

// RedeploymentLogEntry represents a redeployment operation log entry.
type RedeploymentLogEntry struct {
	ID            int64      `json:"id"`
	Operation     string     `json:"operation"`
	AgentID       string     `json:"agent_id"`
	Phase         string     `json:"phase"`
	Status        string     `json:"status"`
	Details       string     `json:"details,omitempty"`
	SQLiteBackup  string     `json:"sqlite_backup,omitempty"`
	GenesisBackup string     `json:"genesis_backup,omitempty"`
	StartedAt     *time.Time `json:"started_at,omitempty"`
	CompletedAt   *time.Time `json:"completed_at,omitempty"`
	Error         string     `json:"error,omitempty"`
}

// RedeploymentLock represents the singleton redeployment lock.
type RedeploymentLock struct {
	LockedBy  string    `json:"locked_by"`
	LockedAt  time.Time `json:"locked_at"`
	Operation string    `json:"operation"`
	ExpiresAt time.Time `json:"expires_at"`
}

// AgentStore defines the interface for network agent management.
type AgentStore interface {
	ListAgents(ctx context.Context) ([]*AgentEntry, error)
	GetAgent(ctx context.Context, agentID string) (*AgentEntry, error)
	// GetAgentByName looks up an agent by its display name (e.g. "claude-code/sage").
	// Returns nil, nil if no agent matches.
	GetAgentByName(ctx context.Context, name string) (*AgentEntry, error)
	CreateAgent(ctx context.Context, agent *AgentEntry) error
	UpdateAgent(ctx context.Context, agent *AgentEntry) error
	RemoveAgent(ctx context.Context, agentID string) error
	UpdateAgentStatus(ctx context.Context, agentID, status string) error
	UpdateAgentLastSeen(ctx context.Context, agentID string, lastSeen time.Time) error
	BackfillFirstSeen(ctx context.Context, agentID string, firstSeen time.Time) error
	// RotateAgentKey generates a new Ed25519 keypair for the agent, updates the
	// agent record and re-attributes all memories from oldAgentID to the new ID.
	// Both operations run in a single transaction. Returns the new agent_id
	// (hex-encoded public key) and the Ed25519 seed for bundle generation.
	RotateAgentKey(ctx context.Context, oldAgentID string) (newAgentID string, seed []byte, err error)
	// ReassignMemories atomically moves all memories from sourceAgentID to targetAgentID.
	// Returns the count of memories reassigned.
	ReassignMemories(ctx context.Context, sourceAgentID, targetAgentID string) (int64, error)
	// ListAgentTags returns all tags used by memories belonging to a specific agent
	ListAgentTags(ctx context.Context, agentID string) ([]TagCount, error)
	// ListAgentDomains returns the distinct domain_tag values across the
	// agent's memories, ordered by participation frequency (most-active first).
	ListAgentDomains(ctx context.Context, agentID string) ([]string, error)
	// Redeployment
	AcquireRedeployLock(ctx context.Context, lockedBy, operation string, ttl time.Duration) error
	ReleaseRedeployLock(ctx context.Context) error
	GetRedeployLock(ctx context.Context) (*RedeploymentLock, error)
	InsertRedeployLog(ctx context.Context, entry *RedeploymentLogEntry) error
	GetRedeployLog(ctx context.Context, operation string) ([]*RedeploymentLogEntry, error)
	// GetLatestRedeployLog returns the single most-recent redeployment log entry
	// (highest id) across all operations, or nil if the log is empty. Used to
	// report the current phase and terminal outcome (completed/failed) of a
	// redeployment for status polling.
	GetLatestRedeployLog(ctx context.Context) (*RedeploymentLogEntry, error)
	UpdateRedeployLog(ctx context.Context, id int64, status, errorMsg string) error
	// ClearStaleRedeployLogs marks any lingering in_progress redeployment_log
	// rows as rolled_back (an abandoned/crashed run leaves them frozen, which
	// would otherwise wedge the status poll forever). Returns the count cleared.
	ClearStaleRedeployLogs(ctx context.Context) (int, error)
}

// Pipeline hardening limits (E8c). These bound the pipe surface against a slow
// disk-exhaustion DoS — a flood of large, never-claimed work items. They are
// enforced at the store layer so every write path is covered by one chokepoint:
// the agent REST handler, the MCP tools (which tunnel back through REST), and
// the dashboard operator handler (which calls InsertPipeline directly). The
// REST/dashboard handlers add matching request-body checks as fast-fail
// defense in depth.
const (
	// MaxPipeContentBytes caps a single pipe payload and a single result.
	// 256 KiB is far larger than any real agent work item yet leaves ample
	// headroom under the 1 MiB request-body cap (decodeJSON / MaxBytesReader)
	// even after JSON string escaping.
	MaxPipeContentBytes = 256 << 10 // 256 KiB
	// MaxPipeIntentBytes caps the short intent descriptor.
	MaxPipeIntentBytes = 8 << 10 // 8 KiB
	// MaxOpenPipesPerAgent caps the non-terminal (pending or claimed) transient
	// pipelines a single requester identity may hold open at once. Rows with a
	// lifetime beyond durableMessageQuotaHorizon use the separate durable-message
	// ceiling below so canonical Messages cannot be wedged at the transient cap.
	MaxOpenPipesPerAgent = 256
	// MaxOpenDurableMessagesPerAgent caps non-terminal durable messages per
	// verified requester identity. Durable canonical Messages default to the
	// 100-year CanonicalMessageLifetime and are deliberately excluded from stale
	// pipeline expiry, so they need their own bounded outbox allowance.
	MaxOpenDurableMessagesPerAgent = 1024
	// durableMessageQuotaHorizon separates auto-expiring pipeline work (maximum
	// caller TTL of 24h, legacy stale backstop of 48h) from durable Messages.
	durableMessageQuotaHorizon = 48 * time.Hour
	// MaxOpenPipesPerPeer bounds one authenticated federation chain even when
	// it has many legitimate local agent identities.
	MaxOpenPipesPerPeer = 1024
	// MaxOpenPipesGlobal caps non-terminal pipes across all requesters, so
	// many identities cannot collectively exhaust disk.
	MaxOpenPipesGlobal = 10000
)

// Pipeline guard errors. Callers distinguish these with errors.Is and map them
// to HTTP 413 (too large) and 429 (quota).
var (
	ErrPipePayloadTooLarge    = errors.New("pipeline payload exceeds maximum size")
	ErrPipeResultTooLarge     = errors.New("pipeline result exceeds maximum size")
	ErrPipeIntentTooLarge     = errors.New("pipeline intent exceeds maximum size")
	ErrPipeQuotaPerAgent      = errors.New("too many open pipelines for this requester")
	ErrMessageQuotaPerAgent   = errors.New("too many open durable messages for this requester")
	ErrPipeQuotaPerPeer       = errors.New("too many open pipelines from this federation peer")
	ErrPipeQuotaGlobal        = errors.New("too many open pipelines on this node")
	ErrPipeContentUnavailable = errors.New("pipeline content is unavailable while the vault is locked")
	// ErrPipelineUnsupported marks a pipeline capability the active store
	// backend does not implement at all (PostgresStore stubs the whole
	// pipeline surface today). Callers must distinguish it with errors.Is and
	// surface it as a capability gap: rendering it as an empty result would
	// tell a sender "you have no replies" when the truth is "this node cannot
	// answer that question".
	ErrPipelineUnsupported        = errors.New("pipeline capability is not supported by this store backend")
	ErrMessageIdempotencyConflict = errors.New("message idempotency key was already used for different content")
	ErrMessageReceiveConflict     = errors.New("message receive token was already used with different parameters")
	ErrMessageReceiveQuota        = errors.New("too many retained message receive tokens for this agent")
	ErrMessageReceiveExpired      = errors.New("message receive replay is no longer retained")
	ErrMessageReplyConflict       = errors.New("message already has a different reply")
	ErrMessageNotFound            = errors.New("message not found")
	// ErrMessageFederatedCompatibilityScope is returned only after the caller
	// has been proven to be the exact recipient of a claimed inbound federated
	// pipeline row. It lets the canonical Messages facade select the negotiated
	// federation reply path without treating an ordinary typed 404 as a licence
	// to bypass claimant-session fencing.
	ErrMessageFederatedCompatibilityScope = errors.New("message uses the federated compatibility reply path")
	// ErrMessageLegacyProviderCompatibilityScope is returned only after an
	// exact claimed_by identity and claimant-session receipt prove ownership of
	// a local provider-addressed legacy row. It permits the compatibility pipe
	// result path without treating a canonical typed 404 as a fallback signal.
	ErrMessageLegacyProviderCompatibilityScope = errors.New("message uses the legacy provider compatibility reply path")
	// ErrMessageClaimedByOtherSession separates "another session of THIS
	// agent holds the claim" from "no such message". Collapsing the two let
	// the MCP client treat a fence rejection as an absent route and retry
	// unfenced. Distinguishing them leaks nothing: the caller has already
	// been proven to be the addressed recipient before the fence is applied.
	ErrMessageClaimedByOtherSession = errors.New("message is claimed by another session of this agent")
)

// PipelineMessage represents an ephemeral agent-to-agent work item.
// These are NOT memories — they are transient messages that auto-expire.
type PipelineMessage struct {
	PipeID         string    `json:"pipe_id"`
	FromAgent      string    `json:"from_agent"`
	FromProvider   string    `json:"from_provider"`
	ToAgent        string    `json:"to_agent,omitempty"`
	ToProvider     string    `json:"to_provider"`
	Intent         string    `json:"intent"`
	Payload        string    `json:"payload"`
	Result         string    `json:"result,omitempty"`
	CompletionKind string    `json:"completion_kind,omitempty"`
	CloseReason    string    `json:"close_reason,omitempty"`
	Status         string    `json:"status"` // pending, claimed, completed, expired, failed
	CreatedAt      time.Time `json:"created_at"`
	ClaimedBy      string    `json:"claimed_by,omitempty"`
	// ClaimedSessionID is opaque MCP coordination metadata. It distinguishes
	// concurrent runtimes that intentionally share one signed agent identity;
	// it is not an authorization principal.
	ClaimedSessionID string `json:"claimant_session_id,omitempty"`
	// ClaimRevision is a monotonic ABA fence for explicit session handoff.
	// It changes only when claimant-session ownership changes.
	ClaimRevision uint64     `json:"claim_revision,omitempty"`
	ClaimedAt     *time.Time `json:"claimed_at,omitempty"`
	CompletedAt   *time.Time `json:"completed_at,omitempty"`
	ExpiresAt     time.Time  `json:"expires_at"`
	JournalID     string     `json:"journal_id,omitempty"`
	// Federation provenance is additive. Empty fields identify an ordinary
	// local pipe. Imported work always receives a fresh local PipeID and keeps
	// the peer's ID in SourcePipeID; outbound work names DestinationChainID so
	// it can never become locally claimable even if agent IDs collide.
	SourceChainID               string `json:"source_chain_id,omitempty"`
	SourcePipeID                string `json:"source_pipe_id,omitempty"`
	DestinationChainID          string `json:"destination_chain_id,omitempty"`
	FederationPolicyEpoch       string `json:"federation_policy_epoch,omitempty"`
	FederationAgreementID       string `json:"federation_agreement_id,omitempty"`
	FederationContactID         string `json:"federation_contact_id,omitempty"`
	FederationContactRevision   string `json:"federation_contact_revision,omitempty"`
	FederationAuthorizationMode string `json:"federation_authorization_mode,omitempty"`
	FederationLinkedRelation    []byte `json:"-"`
	// Receipt negotiation is transport metadata carried only while admitting a
	// federated send. v2 is persisted atomically in the separate inbound receipt
	// binding table; legacy rows remain zero and never acquire evidence by
	// inference.
	FederationReceiptProtocolVersion  int    `json:"-"`
	FederationReceiptContentDigest    string `json:"-"`
	FederationReceiptRecipientChainID string `json:"-"`
	// WakeSeq is the durable exact-recipient wake sequence allocated in the
	// same transaction as a fresh local or inbound federated inbox insertion. It is
	// process-local return metadata only and is never stored in the pipeline
	// row or exposed as message/delivery/read evidence.
	WakeSeq uint64 `json:"-"`
}

// PipelineStore defines the interface for agent-to-agent pipeline storage.
type PipelineStore interface {
	InsertPipeline(ctx context.Context, msg *PipelineMessage) error
	GetPipeline(ctx context.Context, pipeID string) (*PipelineMessage, error)
	GetInbox(ctx context.Context, agentID, provider string, limit int) ([]*PipelineMessage, error)
	// GetInboxHistory returns the authenticated recipient's retained pipeline
	// history without claiming or otherwise changing any row. A provider-routed
	// item is visible to its provider while pending, then only to its successful
	// claimant once it has been claimed.
	GetInboxHistory(ctx context.Context, agentID, provider string, limit int) ([]*PipelineMessage, error)
	// GetOutbox returns retained messages originated by this local agent without
	// acknowledging or changing any row. Imported foreign messages never appear
	// in a local agent's outbox merely because their source ID happens to match.
	GetOutbox(ctx context.Context, agentID string, limit int) ([]*PipelineMessage, error)
	ClaimPipeline(ctx context.Context, pipeID, agentID string) error
	CompletePipeline(ctx context.Context, pipeID, agentID, result, journalID string) error
	GetCompletedForSender(ctx context.Context, agentID string, limit int) ([]*PipelineMessage, error)
	ListPipelines(ctx context.Context, status string, limit int) ([]*PipelineMessage, error)
	PipelineStats(ctx context.Context) (map[string]int, error)
	ExpirePipelines(ctx context.Context) (int, error)
	// ExpireStalePipelines flips pending/claimed rows created before olderThan
	// to 'expired' regardless of their TTL, bounding the lifetime of a
	// never-claimed pipe even if it carried an oversized expires_at.
	ExpireStalePipelines(ctx context.Context, olderThan time.Time) (int, error)
	PurgePipelines(ctx context.Context, olderThan time.Time) (int, error)
}

// PipelineInboxCounter is the passive, payload-free probe used by sage_turn.
// It does not claim, acknowledge, decrypt, or return message content.
type PipelineInboxCounter interface {
	CountPendingInbox(ctx context.Context, agentID, provider string) (int, error)
}

// PipelineReplySummary is the payload-free scalar answer behind
// GET /v1/pipe/results?count_only=1. It carries no reply body, no intent, and
// no message identifier.
//
// Count is deliberately the CURRENT RETAINED TOTAL, not an unread counter: no
// read state exists anywhere on this path, which is what keeps the probe
// passive and safe to repeat on every sage_inbox call. Canonical msg-* replies
// are durable, while deprecated pipe-* compatibility rows may age out, so a
// caller must neither treat this as monotonic nor present it as pending work.
//
// NewestCompletedAt is the high-water mark that makes the retained total
// actionable without server-held read state: a caller remembers the value it
// saw on an EARLIER probe and passes that earlier value back as the reply
// read's `since`. The filter is inclusive at the boundary so a reply that lands
// later in the same SQLite millisecond cannot be hidden; callers may therefore
// see boundary rows again and should deduplicate by message_id. It is nil when
// no reply is retained.
type PipelineReplySummary struct {
	Count             int
	NewestCompletedAt *time.Time
}

// PipelineResultCounter is the passive, payload-free sender-side probe behind
// GET /v1/pipe/results?count_only=1 and the sage_inbox reply pointer. It must
// answer with EXACTLY the scope of PipelineStore.GetCompletedForSender, so the
// inbox can never advertise replies an agent cannot read (or hide replies it
// can). It is deliberately optional: a backend that cannot answer it makes the
// route report a capability gap rather than a silent zero.
type PipelineResultCounter interface {
	SummarizeCompletedForSender(ctx context.Context, agentID string) (PipelineReplySummary, error)
}

// PipelineReplyPager is the backward pager for the sender-side reply
// projection. Without it the reachable reply set is exactly the newest page,
// and every older reply is permanently unreadable through the canonical tool
// while the inbox pointer keeps counting it.
//
// The cursor is COMPOSITE — (before, beforeID) — and must stay that way.
// `completed_at` is stored at millisecond resolution and is not unique, so a
// bound on the timestamp alone cannot separate the rows a page already returned
// from the rows it did not; every reply sharing the boundary millisecond would
// be skipped forever while the count probe kept advertising it. Implementations
// must order by (completed_at DESC, pipe_id DESC) and resume strictly after the
// composite cursor. An empty beforeID means "strictly older than this instant",
// a coarse time filter rather than a pager cursor.
//
// Paging stays stateless, passive, and replay-safe: the client carries the
// cursor, the server holds nothing, and repeating a call with the same bound
// returns the same rows. Scope is identical to GetCompletedForSender — exact
// original sender only.
type PipelineReplyPager interface {
	GetCompletedForSenderBefore(
		ctx context.Context, agentID string, before time.Time, beforeID string, limit int,
	) ([]*PipelineMessage, error)
}

// MessageStatus is the payload-free sender-only projection used by the
// canonical Messages API. It intentionally contains neither request/result
// content nor proof material, so it remains available while the vault is
// locked and cannot become a message-existence oracle for other callers.
type MessageStatus struct {
	MessageID       string     `json:"message_id"`
	Scope           string     `json:"scope"`
	TransportStatus string     `json:"transport_status"`
	ReadStatus      string     `json:"read_status"`
	ReadEvidence    string     `json:"read_evidence,omitempty"`
	WorkflowStatus  string     `json:"workflow_status"`
	CompletionKind  string     `json:"completion_kind,omitempty"`
	SentAt          time.Time  `json:"sent_at"`
	DeliveredAt     *time.Time `json:"delivered_at,omitempty"`
	ReadAt          *time.Time `json:"read_at,omitempty"`
	CompletedAt     *time.Time `json:"completed_at,omitempty"`
	ExpiresAt       time.Time  `json:"expires_at"`
	TerminalAt      *time.Time `json:"terminal_at,omitempty"`
	TerminalReason  string     `json:"terminal_reason,omitempty"`
}

// MessageWakeState is payload-free exact-recipient inbox wake metadata. Seq is
// monotonic and advances only for a fresh canonical local pending insertion;
// Pending reports unfinished recipient work, whether still claimable or held
// by a claimant session. It is not delivery/read/presence evidence.
type MessageWakeState struct {
	Seq     uint64 `json:"seq"`
	Pending bool   `json:"pending"`
}

// ClaimedElsewhereMessage is the payload-free recovery projection for an
// unfinished message whose claim belongs to another runtime sharing the exact
// recipient or persisted claimed-owner identity. It is sufficient for CAS handoff without exposing
// sender, intent, payload, result, or federation provenance.
type ClaimedElsewhereMessage struct {
	MessageID         string
	ClaimantSessionID string
	ClaimRevision     uint64
	CreatedAt         time.Time
	CreatedAtCursor   string
	ClaimedAt         *time.Time
	ExpiresAt         time.Time
	Foreign           bool
}

// MessageStore is the canonical local Messages service. Legacy pipeline
// routes remain compatibility wrappers over the same pipeline_messages rows;
// these methods add durable request idempotency and exact receipt evidence,
// not a second queue.
type MessageStore interface {
	SendLocalMessage(ctx context.Context, idempotencyKey string, msg *PipelineMessage) (*PipelineMessage, bool, error)
	// AdmitLocalMessage is the unkeyed sibling of SendLocalMessage: it inserts
	// an exact-local row and advances that recipient's wake sequence in ONE
	// transaction. Bare InsertPipeline must not be used for exact-local
	// canonical work, because wake consumers cannot observe a row with no wake
	// generation as newly admitted work.
	AdmitLocalMessage(ctx context.Context, msg *PipelineMessage) (*PipelineMessage, error)
	SendFederatedMessage(ctx context.Context, idempotencyKey string, msg *PipelineMessage, event *PipelineTransportOutbox) (*PipelineMessage, bool, error)
	ReceiveLocalMessages(ctx context.Context, agentID, provider, receiveToken string, limit int, claimantSessionID ...string) ([]*PipelineMessage, bool, error)
	ClaimExactLocalMessageWithSession(ctx context.Context, receiverID, messageID, claimantSessionID string) error
	GetOwnClaimedUnfinishedMessages(ctx context.Context, receiverID, claimantSessionID string, limit int) ([]*PipelineMessage, int, error)
	CountClaimedLocalMessagesElsewhere(ctx context.Context, receiverID, claimantSessionID string) (int, error)
	GetClaimedMessagesElsewhere(ctx context.Context, receiverID, claimantSessionID string, limit int, afterCreatedAt, afterMessageID string) ([]ClaimedElsewhereMessage, int, bool, error)
	HandoffLocalMessageClaim(ctx context.Context, receiverID, messageID, fromSessionID, toSessionID string, expectedRevision uint64) (bool, uint64, error)
	ReplyLocalMessage(ctx context.Context, receiverID, messageID, result string, claimantSessionID ...string) (bool, error)
	AcknowledgeLocalMessageRead(ctx context.Context, receiverID, messageID string) (bool, error)
	GetMessageStatusForSender(ctx context.Context, senderID, messageID string) (*MessageStatus, error)
	GetMessageWakeState(ctx context.Context, recipientID string) (MessageWakeState, error)
}

// InboxActivityStore is the payload-free novelty clock shared by task notices
// and sender-visible replies. It is deliberately separate from MessageWakeState:
// activity is something to inspect, never unfinished work that may block Stop.
type InboxActivityStore interface {
	AdvanceInboxActivity(ctx context.Context, agentID string) (uint64, error)
	GetInboxActivitySequence(ctx context.Context, agentID string) (uint64, error)
	GetInboxActivityEpoch(ctx context.Context) (string, error)
}

// PipelineAgentProof preserves the exact already-verified local REST request
// signature for delayed peer verification. SQLite vault-encrypts this complete
// tuple at rest; encrypting only CanonicalRequest would leave its signature and
// nonce as an offline oracle for guesses at low-entropy payloads.
type PipelineAgentProof struct {
	AgentID          string `json:"agent_id"`
	Signature        []byte `json:"signature"`
	Timestamp        int64  `json:"timestamp"`
	Nonce            []byte `json:"nonce,omitempty"`
	CanonicalRequest []byte `json:"canonical_request"`
}

// PipelineTransportOutbox is transport metadata attached to one authoritative
// pipeline row. It is not a second inbox or public state machine.
type PipelineTransportOutbox struct {
	EventID                string
	PipeID                 string
	RemoteChainID          string
	EventKind              string
	PolicyEpoch            string
	AgreementID            string
	ContactID              string
	ContactRevision        string
	AuthorizationMode      string
	LinkedRelation         []byte
	SourceAgentID          string
	TargetAgentID          string
	ReceiptProtocolVersion int
	Proof                  PipelineAgentProof
	State                  string
	Attempts               int
	NextAttemptAt          time.Time
	CreatedAt              time.Time
	ExpiresAt              time.Time
	DeliveredAt            *time.Time
	LastError              string
}

type PipelineTransportDedup struct {
	RemoteChainID        string
	PolicyEpoch          string
	AgreementID          string
	ContactID            string
	ContactRevision      string
	AuthorizationMode    string
	LinkedRelationDigest string
	SourceAgentID        string
	TargetAgentID        string
	EventKind            string
	RemotePipeID         string
	ContentHash          []byte
	ProofHash            []byte
	LocalPipeID          string
	Outcome              string
	ExpiresAt            time.Time
}

// PipelineDeliveryUpdate is a payload-free terminal transport notice for the
// local agent that signed a federated send or result. It deliberately exposes
// no message content or proof bytes; LastError is peer-originated diagnostic
// text and callers must present it as external/untrusted.
type PipelineDeliveryUpdate struct {
	EventID       string    `json:"event_id"`
	PipeID        string    `json:"pipe_id"`
	EventKind     string    `json:"event_kind"`
	RemoteChainID string    `json:"remote_chain_id"`
	TargetAgentID string    `json:"target_agent_id"`
	State         string    `json:"state"`
	Attempts      int       `json:"attempts"`
	LastError     string    `json:"last_error"`
	CreatedAt     time.Time `json:"created_at"`
}

// PipelineTransportUpdateStore is optional because federated transport is a
// SQLite extension. It gives the signer actionable terminal delivery feedback
// without broadening the ordinary pipeline store contract.
type PipelineTransportUpdateStore interface {
	ListPipelineDeliveryUpdates(ctx context.Context, agentID string, limit int) ([]*PipelineDeliveryUpdate, error)
}

// FederatedPipelineStore is the optional SQLite transport extension. Backends
// that do not implement it keep the existing local PipelineStore behavior and
// do not advertise federated delivery.
type FederatedPipelineStore interface {
	PipelineStore
	InsertPipelineWithTransport(ctx context.Context, msg *PipelineMessage, event *PipelineTransportOutbox) error
	CompleteFederatedPipelineWithTransport(ctx context.Context, pipeID, agentID, result string, event *PipelineTransportOutbox) error
	AdmitFederatedPipeline(ctx context.Context, msg *PipelineMessage, dedup *PipelineTransportDedup) (localPipeID string, duplicate bool, err error)
	ApplyFederatedPipelineResult(ctx context.Context, pipeID, result string, dedup *PipelineTransportDedup) (duplicate bool, err error)
	GetPipelineTransport(ctx context.Context, eventID string) (*PipelineTransportOutbox, error)
	ListPendingPipelineTransport(ctx context.Context, now time.Time, limit int) ([]*PipelineTransportOutbox, error)
	MarkPipelineTransportDelivered(ctx context.Context, eventID string) error
	RecordPipelineTransportFailure(ctx context.Context, eventID, detail string, nextAttempt time.Time, terminal bool) error
	PurgeExpiredPipelineTransport(ctx context.Context, now time.Time) (int, error)
}

// AgentNotification is a durable, one-way notice for an agent. Unlike a
// PipelineMessage it is not a claimable work request and requires no result.
type AgentNotification struct {
	NotificationID    string    `json:"notification_id"`
	AgentID           string    `json:"agent_id"`
	Kind              string    `json:"kind"`
	TaskID            string    `json:"task_id"`
	AssignmentVersion int64     `json:"assignment_version"`
	Domain            string    `json:"domain"`
	Title             string    `json:"title"`
	State             string    `json:"state"`
	CreatedAt         time.Time `json:"created_at"`
}

// TaskAssignmentResult describes one atomic assignment transition.
type TaskAssignmentResult struct {
	Changed             bool
	Assignee            string
	AssignmentVersion   int64
	TaskStatus          string
	NotificationCreated bool
}

// TaskAssignmentStore is implemented by stores that support dashboard task
// assignment and durable agent notifications. Assignment, status, generation,
// pickup reset, and notification creation must commit atomically.
type TaskAssignmentStore interface {
	AssignTaskAndNotify(ctx context.Context, memoryID, assignee string) (*TaskAssignmentResult, error)
	CompleteTaskAsAgent(ctx context.Context, memoryID, agentID string, status memory.TaskStatus) (bool, error)
	PeekAgentNotifications(ctx context.Context, agentID string, limit int) ([]*AgentNotification, error)
	AcknowledgeAgentNotifications(ctx context.Context, agentID string, notificationIDs []string) ([]string, error)
	SupersedeAgentNotifications(ctx context.Context, agentID string, notificationIDs []string) error
	TakeAgentNotifications(ctx context.Context, agentID string, limit int) ([]*AgentNotification, error)
}

// TaskBoardOrderStore persists the operator's within-column Kanban ordering.
// Task content remains governed memory; ordering is local board state.
type TaskBoardOrderStore interface {
	ReorderTasks(ctx context.Context, taskStatus memory.TaskStatus, orderedIDs []string) error
}

// GovernanceStore defines the interface for governance proposal and vote storage.
type GovernanceStore interface {
	InsertGovProposal(ctx context.Context, proposal *GovProposal) error
	GetGovProposal(ctx context.Context, proposalID string) (*GovProposal, error)
	UpdateGovProposalStatus(ctx context.Context, proposalID, status string, executedHeight *int64) error
	ListGovProposals(ctx context.Context, status string) ([]*GovProposal, error)
	InsertGovVote(ctx context.Context, vote *GovVote) error
	GetGovVotes(ctx context.Context, proposalID string) ([]*GovVote, error)
}

// OffchainStore is the combined interface for all off-chain storage operations.
// Both PostgresStore and SQLiteStore implement this interface, allowing the ABCI
// app to work with either backend.
type OffchainStore interface {
	MemoryStore
	ValidatorScoreStore
	AccessStore
	OrgStore
	AgentStore
	PipelineStore
	GovernanceStore
	Ping(ctx context.Context) error
	// ClaimProjectionBatch records the consensus block whose off-chain mirror is
	// about to be applied. It MUST be called on the transaction-scoped store
	// supplied by RunInTx, in the same transaction as every projection write.
	// The bool is true only for the first application of (height, appHash); an
	// exact block replay returns false so callers skip the already-committed
	// writes. Reusing a height with a different AppHash fails closed.
	ClaimProjectionBatch(ctx context.Context, height int64, appHash []byte) (bool, error)
	// RunInTx executes fn within a database transaction. If fn returns an error,
	// the transaction is rolled back; otherwise it is committed. The OffchainStore
	// passed to fn is scoped to the transaction — all writes through it are atomic.
	RunInTx(ctx context.Context, fn func(tx OffchainStore) error) error
	// RunInAgentContactTx is the projection variant for a batch that may create
	// or update network_agents. SQLite takes the contact write lease before its
	// write mutex so federation readers cannot observe or act on a half-generation;
	// backends without federated contact projection may delegate to RunInTx.
	RunInAgentContactTx(ctx context.Context, fn func(tx OffchainStore) error) error
}

// OrgStore defines the interface for organization, department, and federation storage.
type OrgStore interface {
	InsertOrg(ctx context.Context, org *OrgEntry) error
	GetOrg(ctx context.Context, orgID string) (*OrgEntry, error)
	InsertOrgMember(ctx context.Context, member *OrgMemberEntry) error
	RemoveOrgMember(ctx context.Context, orgID, agentID string, height int64) error
	UpdateMemberClearance(ctx context.Context, orgID, agentID string, clearance ClearanceLevel) error
	GetOrgMembers(ctx context.Context, orgID string) ([]*OrgMemberEntry, error)
	InsertFederation(ctx context.Context, fed *FederationEntry) error
	GetFederation(ctx context.Context, federationID string) (*FederationEntry, error)
	ApproveFederation(ctx context.Context, federationID string, height int64) error
	RevokeFederation(ctx context.Context, federationID string, height int64) error
	GetActiveFederations(ctx context.Context, orgID string) ([]*FederationEntry, error)
	UpdateMemoryClassification(ctx context.Context, memoryID string, classification ClearanceLevel) error
	// Department methods
	InsertDept(ctx context.Context, dept *DeptEntry) error
	GetDept(ctx context.Context, orgID, deptID string) (*DeptEntry, error)
	GetOrgDepts(ctx context.Context, orgID string) ([]*DeptEntry, error)
	InsertDeptMember(ctx context.Context, member *DeptMemberEntry) error
	RemoveDeptMember(ctx context.Context, orgID, deptID, agentID string, height int64) error
	GetDeptMembers(ctx context.Context, orgID, deptID string) ([]*DeptMemberEntry, error)
	UpdateDeptMemberClearance(ctx context.Context, orgID, deptID, agentID string, clearance ClearanceLevel) error
}
