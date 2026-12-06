package abci

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	abcitypes "github.com/cometbft/cometbft/abci/types"
	cmtproto "github.com/cometbft/cometbft/proto/tendermint/types"
	"github.com/dgraph-io/badger/v4"
	"github.com/rs/zerolog"

	"github.com/l33tdawg/sage/internal/auth"
	"github.com/l33tdawg/sage/internal/authzdenial"
	"github.com/l33tdawg/sage/internal/consensuskeys"
	"github.com/l33tdawg/sage/internal/contentvalidator"
	"github.com/l33tdawg/sage/internal/governance"
	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/metrics"
	"github.com/l33tdawg/sage/internal/poe"
	"github.com/l33tdawg/sage/internal/scope"
	"github.com/l33tdawg/sage/internal/store"
	memorytags "github.com/l33tdawg/sage/internal/tags"
	"github.com/l33tdawg/sage/internal/tx"
	"github.com/l33tdawg/sage/internal/validator"

	cryptoproto "github.com/cometbft/cometbft/proto/tendermint/crypto"
)

// pendingWrite represents a PostgreSQL write buffered until Commit.
type pendingWrite struct {
	writeType string // "memory", "memory_tags", "triples", "challenge", "vote", "corroborate", "epoch_score", "validator_score", "status_update", "access_grant", "access_request", "access_revoke", "access_log", "domain_register", "access_request_status", "org_register", "org_member", "org_member_remove", "org_member_clearance", "federation", "federation_approve", "federation_revoke", "mem_classification", "dept_register", "dept_member", "dept_member_remove", "agent_register", "agent_update", "agent_permission"
	data      interface{}
}

type memoryTagsData struct {
	MemoryID string
	Tags     []string
}

// statusUpdate carries the fields needed to update a memory's status in PostgreSQL.
type statusUpdate struct {
	MemoryID string
	Status   memory.MemoryStatus
	At       time.Time
	// app-v17 two-phase challenge (C3/C-D3): populated ONLY when Status is
	// "challenged" (park). DisputedHeight is the challenge-EXECUTION height — the
	// off-chain mirror records it so ResolveChallengedMemories can distinguish a
	// live v17 dispute from a legacy pre-fork challenged row, and DisputedQuorum
	// carries the deterministically-measured modify-verb-holder count for display.
	// Both zero for every non-park status update.
	DisputedHeight int64
	DisputedQuorum uint32
}

// accessRevokeData carries the fields needed to revoke a grant in PostgreSQL.
type accessRevokeData struct {
	Domain    string
	GranteeID string
	Height    int64
}

// accessRequestStatusUpdate carries the fields needed to update an access request status in PostgreSQL.
type accessRequestStatusUpdate struct {
	RequestID string
	Status    string
	Height    int64
}

// orgMemberRemoveData carries the fields needed to remove an org member in PostgreSQL.
type orgMemberRemoveData struct {
	OrgID   string
	AgentID string
	Height  int64
}

// orgClearanceData carries the fields needed to update a member's clearance in PostgreSQL.
type orgClearanceData struct {
	OrgID     string
	AgentID   string
	Clearance store.ClearanceLevel
}

// federationApproveData carries the fields needed to approve a federation in PostgreSQL.
type federationApproveData struct {
	FederationID string
	Height       int64
}

// federationRevokeData carries the fields needed to revoke a federation in PostgreSQL.
type federationRevokeData struct {
	FederationID string
	Height       int64
}

// deptMemberRemoveData carries the fields needed to remove a dept member in PostgreSQL.
type deptMemberRemoveData struct {
	OrgID   string
	DeptID  string
	AgentID string
	Height  int64
}

// agentUpdateData carries the fields needed to update an agent in offchain store.
type agentUpdateData struct {
	AgentID string
	Name    string
	BootBio string
}

// agentPermissionData carries the fields needed to update agent permissions in offchain store.
type agentPermissionData struct {
	AgentID       string
	Clearance     int
	DomainAccess  string
	VisibleAgents string
	OrgID         string
	DeptID        string
	Capabilities  store.AgentCapabilities
}

// shortConsensusID keeps transaction logs safe for legacy human-readable org
// and department IDs as well as canonical 64-hex agent IDs. Valid historical
// IDs keep the exact same first-16 display; malformed or legacy short payload
// fields can no longer panic FinalizeBlock after a state mutation.
func shortConsensusID(id string) string {
	if len(id) > 16 {
		return id[:16]
	}
	return id
}

func isCanonicalAgentID(agentID string) bool {
	pub, err := auth.AgentIDToPublicKey(agentID)
	return err == nil && auth.PublicKeyToAgentID(pub) == agentID
}

// memClassificationData carries the fields needed to update a memory's classification in PostgreSQL.
type memClassificationData struct {
	MemoryID       string
	Classification store.ClearanceLevel
}

// memoryReassignData carries the fields needed to reassign memories in offchain store.
type memoryReassignData struct {
	SourceAgentID string
	TargetAgentID string
}

// govProposalData carries governance proposal data for offchain write in Commit.
type govProposalData struct {
	ProposalID    string
	Operation     string
	TargetID      string
	TargetPower   int64
	ProposerID    string
	Status        string
	CreatedHeight int64
	ExpiryHeight  int64
	Reason        string
}

// govVoteData carries governance vote data for offchain write in Commit.
type govVoteData struct {
	ProposalID  string
	ValidatorID string
	Decision    string
	Height      int64
}

// govStatusUpdateData carries governance proposal status update for offchain write in Commit.
type govStatusUpdateData struct {
	ProposalID     string
	Status         string
	ExecutedHeight int64
}

// validatorSetAdapter wraps ValidatorSet to satisfy governance.ValidatorProvider.
type validatorSetAdapter struct {
	vs *validator.ValidatorSet
}

func (a *validatorSetAdapter) GetValidator(id string) (int64, bool) {
	v, ok := a.vs.GetValidator(id)
	if !ok {
		return 0, false
	}
	return v.Power, true
}

func (a *validatorSetAdapter) GetAll() map[string]int64 {
	result := make(map[string]int64)
	for _, v := range a.vs.GetAll() {
		result[v.ID] = v.Power
	}
	return result
}

func (a *validatorSetAdapter) Size() int {
	return a.vs.Size()
}

// triplesData carries knowledge triples buffered for Commit.
type triplesData struct {
	MemoryID string
	Triples  []memory.KnowledgeTriple
}

// suppCacheEntry wraps supplementary data with a timestamp for eviction.
type suppCacheEntry struct {
	data      *memory.SupplementaryData
	storedAt  time.Time
	retainFor time.Duration
}

// SupplementaryCache bridges REST API → ABCI for data that doesn't travel on-chain.
// The REST handler stores supplementary data here before broadcasting a tx; ABCI
// FinalizeBlock reads it when building the pending write for Commit, ensuring
// strict consensus-first ordering while preserving off-chain data like embeddings.
type SupplementaryCache struct {
	mu    sync.RWMutex
	items map[string]*suppCacheEntry

	// evicting is true only while the live REST bridge has non-empty work and
	// one bounded eviction loop owns it. Starting the loop lazily matters: most
	// standalone ABCI instances never receive supplementary REST data, and a
	// constructor-started goroutine would outlive short-lived replay/test apps.
	evicting bool

	// finalizeParent/consumed are populated only on a transaction-local clone.
	// They let a successful Commit remove exactly the cache entries consumed by
	// FinalizeBlock, while a panic/discard leaves the live REST bridge untouched.
	finalizeParent *SupplementaryCache
	consumed       map[string]*suppCacheEntry
}

// NewSupplementaryCache creates an empty cache. The automatic eviction loop is
// started lazily by the first Put and exits after the cache becomes empty.
func NewSupplementaryCache() *SupplementaryCache {
	return &SupplementaryCache{items: make(map[string]*suppCacheEntry)}
}

// Put stores supplementary data for a memory ID.
func (c *SupplementaryCache) Put(memoryID string, data *memory.SupplementaryData) {
	c.PutFor(memoryID, data, 60*time.Second)
}

// PutFor stores supplementary data for at least retainFor. REST task submits
// use a duration longer than their configured broadcast_tx_commit timeout so
// the assignee bridge cannot expire while consensus is still deciding. The
// entry is still removed immediately after a successful Commit consumes it.
func (c *SupplementaryCache) PutFor(memoryID string, data *memory.SupplementaryData, retainFor time.Duration) {
	if retainFor <= 0 {
		retainFor = 60 * time.Second
	}
	now := time.Now()
	startEvictor := false
	c.mu.Lock()
	c.pruneExpiredLocked(now)
	c.items[memoryID] = &suppCacheEntry{data: data, storedAt: now, retainFor: retainFor}
	if c.finalizeParent == nil && !c.evicting {
		c.evicting = true
		startEvictor = true
	}
	c.mu.Unlock()
	if startEvictor {
		go c.evictLoop()
	}
}

// Pop retrieves and removes supplementary data for a memory ID.
func (c *SupplementaryCache) Pop(memoryID string) *memory.SupplementaryData {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneExpiredLocked(time.Now())
	entry := c.items[memoryID]
	delete(c.items, memoryID)
	if entry != nil && c.finalizeParent != nil {
		c.consumed[memoryID] = entry
	}
	if entry != nil {
		return entry.data
	}
	return nil
}

// checkpointFinalizeItem preserves one transaction's cache consumption on the
// speculative FinalizeBlock clone. Restoring never writes to the live REST
// cache; a later Pop still applies normal expiry checks to the restored entry.
func (c *SupplementaryCache) checkpointFinalizeItem(memoryID string) func() {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	if c.finalizeParent == nil {
		c.mu.RUnlock()
		return nil
	}
	item, hadItem := c.items[memoryID]
	consumed, hadConsumed := c.consumed[memoryID]
	c.mu.RUnlock()
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if hadItem {
			c.items[memoryID] = item
		} else {
			delete(c.items, memoryID)
		}
		if hadConsumed {
			c.consumed[memoryID] = consumed
		} else {
			delete(c.consumed, memoryID)
		}
	}
}

// cloneForFinalize snapshots the cache without starting another eviction
// goroutine. Entry pointers are immutable after Put; retaining the pointer also
// lets commitConsumed avoid deleting a newer replacement inserted concurrently.
func (c *SupplementaryCache) cloneForFinalize() *SupplementaryCache {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	clone := &SupplementaryCache{
		items:          make(map[string]*suppCacheEntry, len(c.items)),
		finalizeParent: c,
		consumed:       make(map[string]*suppCacheEntry),
	}
	for memoryID, entry := range c.items {
		clone.items[memoryID] = entry
	}
	return clone
}

// commitConsumed publishes only successful FinalizeBlock cache removals.
func (c *SupplementaryCache) commitConsumed() {
	if c == nil || c.finalizeParent == nil || len(c.consumed) == 0 {
		return
	}
	parent := c.finalizeParent
	parent.mu.Lock()
	defer parent.mu.Unlock()
	for memoryID, consumed := range c.consumed {
		if parent.items[memoryID] == consumed {
			delete(parent.items, memoryID)
		}
	}
}

func (c *SupplementaryCache) evictLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		c.mu.Lock()
		c.pruneExpiredLocked(time.Now())
		if len(c.items) == 0 {
			c.evicting = false
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()
	}
}

func (c *SupplementaryCache) pruneExpiredLocked(now time.Time) {
	for id, entry := range c.items {
		retainFor := entry.retainFor
		if retainFor <= 0 {
			retainFor = 60 * time.Second
		}
		if now.Sub(entry.storedAt) > retainFor {
			delete(c.items, id)
		}
	}
}

// appV20AtomicFinalize holds a complete speculative application graph and its
// uncommitted Badger transaction between FinalizeBlock and Commit. The live app
// continues serving CheckTx/Query from the committed graph until Commit
// atomically publishes this one.
type appV20AtomicFinalize struct {
	app   *SageApp
	store *store.BadgerStore
}

// SageApp implements the CometBFT ABCI 2.0 Application interface.
type SageApp struct {
	badgerStore        *store.BadgerStore
	offchainStore      store.OffchainStore
	taintEvidenceStore store.TaintEvidenceStore
	validators         *validator.ValidatorSet
	phiTracker         *poe.PhiTracker
	govEngine          *governance.Engine
	state              *AppState
	logger             zerolog.Logger
	Version            string

	// Process-owned advisory worker; never copied to speculative app clones.
	memoryTaintMirrorWorker *memoryTaintMirrorWorker

	// Cleanup release references are queued during FinalizeBlock and applied
	// only after Commit makes the matching taint cleanup durable.
	taintEvidenceReleaseMu sync.Mutex
	taintEvidenceRelease   map[string]struct{}

	// runtimeViewMu publishes the committed in-memory application view as one
	// coherent unit to off-consensus readers. CometBFT may run CheckTx, Query,
	// Info, and voter callbacks concurrently with Commit. Post-app-v20 Commit
	// replaces state, fork gates, validators, and the governance engine together;
	// exposing those assignments piecemeal can make a REST request construct a
	// transaction under a height/gate combination that never existed.
	//
	// Consensus execution against a speculative app clone never copies or holds
	// this mutex. The live app takes the write lock while making the speculative
	// Badger transaction durable and publishing its matching in-memory clone (or
	// while running the historical pre-v20 in-place FinalizeBlock path). Readers
	// must not call a lock-taking exported accessor while they already hold
	// runtimeViewMu; use the unexported helpers instead.
	runtimeViewMu sync.RWMutex

	// Buffered writes — only flushed to PostgreSQL in Commit
	pendingWrites []pendingWrite

	// canonicalProjectionAuditNeeded is set only on the speculative app when
	// an app-v24 memory-hash reanchor executes successfully. Commit consumes
	// it after the SQL projection and Badger consensus transaction are both
	// durable, then nudges the process-local projection audit below. It is
	// deliberately excluded from AppHash/state persistence: readiness is a
	// local serving concern and SQL must never become consensus input.
	canonicalProjectionAuditNeeded bool

	// flushMaxRetries bounds the SQLITE_BUSY retry loop in Commit. Exposed
	// as a field (not a const) so tests can shrink it to keep the panic
	// path fast.
	flushMaxRetries int

	// SuppCache bridges REST→ABCI for off-chain data (embeddings, triples, provider).
	// Nil in standalone ABCI mode without co-located REST API.
	SuppCache *SupplementaryCache

	// snapshotScheduler is the v7.5 Commit-tail snapshot trigger. nil
	// disables scheduled snapshots; SetSnapshotScheduler wires one
	// in after construction so existing NewSageApp callers don't break.
	snapshotScheduler *SnapshotScheduler

	// syncNotifier is the v11.5 domain-sync Commit-tail hook: when set it
	// receives the memory IDs whose status became committed in this block,
	// strictly AFTER the offchain flush + SaveState (so the SQLite mirror row
	// is guaranteed visible to the callback). Dispatched on a fresh goroutine
	// (the snapshotScheduler.Tick fast/non-blocking contract). NEVER reads or
	// writes consensus state — purely a low-latency nudge; the federation
	// drainer's poll scan is the correctness backstop.
	//
	// An atomic.Pointer (not a bare field) because SetSyncNotifier is wired
	// after the federation Manager is built, which on an existing chain can be
	// AFTER the consensus loop has begun producing blocks — so the install
	// races Commit's read. The atomic makes that publish/read data-race-free;
	// nil load = disabled, a no-op.
	syncNotifier atomic.Pointer[func([]string)]

	// canonicalProjectionAuditNotifier schedules a complete process-local
	// canonical-memory projection audit after a successfully committed app-v24
	// memory-hash reanchor. The callback must only enqueue off-consensus work:
	// it runs after SQL + Badger durability, receives no consensus data, and
	// its failure can never change the already-committed ABCI result.
	canonicalProjectionAuditNotifier atomic.Pointer[func()]

	// v8AppliedHeight is the block at which the v8.0 access-control fork
	// activated. Zero means not yet activated — handlers must take the
	// pre-fork (v7.1.1-equivalent) branch. Populated from the persisted
	// AppliedUpgradeRecord on boot, refreshed in FinalizeBlock when the
	// v8 plan activates. Pre-fork blocks replay byte-identical to v7.1.1
	// because every fork-gated handler reads this field deterministically.
	v8AppliedHeight int64

	// v8_2AppliedHeight is the block at which the v8.2 PoE-weighted
	// quorum fork activated. Same semantics as v8AppliedHeight: zero
	// means pre-fork (Phase-1 equal-weight quorum, byte-identical to
	// v8.1.2); non-zero means quorum after this height consults the
	// persisted poew:<id> weights via postV8_2Fork's strict-greater-than
	// gate.
	v8_2AppliedHeight int64

	// v8_3AppliedHeight is the block at which the v8.3 PoE-signal fork
	// activated. Same semantics as v8_2AppliedHeight: zero means pre-fork
	// (Phase-1 accuracy = cold-start accept-ratio blend, corroboration = 0,
	// vstats:<id> records stay 24 bytes, byte-identical to v8.2.x); non-zero
	// means blocks after this height feed verdict-correctness EWMA and a real
	// per-validator corroboration count into processEpoch, and grow vstats:<id>
	// to 56 bytes. Gated by postV8_3Fork's strict-greater-than.
	v8_3AppliedHeight int64

	// v8_4AppliedHeight is the block at which the v8.4 Domain-factor fork
	// activated. Same semantics as the prior gates: zero means pre-fork
	// (domain is the neutral 0.5 constant everywhere, byte-identical to v8.3.x);
	// non-zero means blocks after this height (a) record each memory's domain in
	// memdomain:<id> at submit, (b) credit a per-domain verdict-correctness EWMA
	// in vstats_domain:<v>:<D> at terminal verdict, and (c) weight a validator's
	// quorum vote on a non-shared-domain memory by its live verdict-correctness
	// IN that domain. Gated by postV8_4Fork's strict-greater-than.
	v8_4AppliedHeight int64

	// v8_5AppliedHeight is the block at which the v8.5 / app-v6 fork
	// (upgrade-machinery hardening) activated. Zero means pre-fork:
	// processUpgradePropose accepts non-canonical plan names and version
	// regressions (byte-identical to v8.4.x), and processUpgradeRevert is the
	// Code-0 no-op stub. Non-zero means blocks after this height (a) reject a
	// propose whose Name != CanonicalUpgradeName(TargetAppVersion), (b) reject
	// a propose whose TargetAppVersion <= currentAppVersion(), and (c) reject
	// an upgrade revert outright (in-band downgrade is replay-unsafe). Gated by
	// postV8_5Fork's strict-greater-than.
	v8_5AppliedHeight int64

	// Layer-2 content-validation gate (deployment-agnostic core). Both are
	// zero-valued by default so a node that never wires a registry and never
	// activates the app-v7 fork behaves bit-for-bit as before. Enforcement is a
	// pure function of consensus state (the app-v7 fork height) AND whether a
	// validator registry is compiled in — there is NO separate runtime enable
	// flag, so two nodes on the same binary cannot disagree on whether the gate
	// is live.
	contentValidators  *contentvalidator.ContentValidatorRegistry // nil => no gate
	appV7AppliedHeight int64                                      // 0   => fork dormant

	// appV8AppliedHeight gates the app-v8 fork: once set (> 0), UpgradePropose
	// no longer self-activates a plan — it routes through the existing 2/3
	// governance quorum (governance.OpUpgrade) and the plan is persisted only
	// after the supermajority accepts. Zero by default, so every existing chain
	// (none has activated app-v8) replays the pre-fork self-activating branch
	// byte-identically. INDEPENDENT gate, like appV7AppliedHeight — NOT part of
	// the v8.x PoE monotonic ladder (excluded from reconcilePoEForkMonotonicity).
	appV8AppliedHeight int64 // 0 => fork dormant

	// appV9AppliedHeight gates the app-v9 fork (v9.1). Once set (> 0) two
	// consensus tightenings take effect at H+1: (1) nonce/replay protection is
	// enforced in the CONSENSUS path (processTx), not only in CheckTx, and (2)
	// processAgentRegister stops honouring a wire-supplied role="admin"
	// (self-grant) and downgrades it to "member". Zero by default, so every
	// existing chain (none has activated app-v9) replays the pre-fork branches
	// byte-identically. INDEPENDENT gate, like appV7/appV8 — NOT part of the
	// v8.x PoE monotonic ladder.
	appV9AppliedHeight int64 // 0 => fork dormant

	// appV10AppliedHeight gates the app-v10 fork (v9.2). Once set (> 0) the
	// corroboration integrity guard takes effect at H+1: processMemorySubmit
	// records the memory's author on-chain (memauthor:), and
	// processMemoryCorroborate rejects a self-corroboration (corroborator is the
	// on-chain author) or a duplicate corroboration (same agent twice). Zero by
	// default, so every existing chain replays the pre-fork branches
	// byte-identically. INDEPENDENT gate, like appV7/appV8/appV9.
	appV10AppliedHeight int64 // 0 => fork dormant

	// appV11AppliedHeight gates the app-v11 fork (v10.0): the per-node SQL→chain
	// admin bootstrap (bootstrapAdminFromSQL) is disabled on the consensus path
	// (it wrote a BadgerDB agent: record off per-node SQL — an AppHash-divergence
	// hazard, #36), and the chain-admin is instead established deterministically
	// at the app-v11 activation block (#35, materializeAppV11Admin). Zero by
	// default, so every existing chain replays the pre-fork branches byte-identically.
	// INDEPENDENT gate, like appV7/appV8/appV9/appV10.
	appV11AppliedHeight int64 // 0 => fork dormant

	// appV12AppliedHeight gates the app-v12 fork (issue #40: idle chain growth).
	// Once set (> 0), FinalizeBlock computes the AppHash EXCLUDING the volatile
	// state: keys (state:height / state:app_hash / state:epoch) that Commit's
	// SaveState rewrites every block. Pre-fork those keys feed the hash, so the
	// AppHash changes on EVERY block — including empty ones — and CometBFT's
	// needProofBlock forces a new empty block each timeout_commit to sign the
	// new hash, overriding CreateEmptyBlocks=false forever. Post-fork the hash
	// is a pure function of real consensus state and reaches a fixed point when
	// the chain is idle, so needProofBlock goes quiet and empty-block production
	// stops. Zero by default, so every existing chain replays the pre-fork hash
	// rule byte-identically. INDEPENDENT gate, like appV7..appV11.
	// KNOWN-FLAWED RULE, superseded by app-v13: the whole state:-prefix
	// exclusion also dropped real consensus state (gov:*, vote:*, …) from the
	// hash. Retained so v12-era blocks replay byte-identically.
	appV12AppliedHeight int64 // 0 => fork dormant

	// appV13AppliedHeight gates the app-v13 fork (v10.5.1): the corrected
	// AppHash rule. Once set (> 0), FinalizeBlock hashes via
	// ComputeAppHashExcludingBookkeeping, skipping EXACTLY the three SaveState
	// bookkeeping keys (state:height / state:app_hash / state:epoch) instead of
	// app-v12's whole state: prefix — restoring hash cover over the governance
	// engine (state:gov:*), memory quorum votes (state:vote:*), consumed
	// markers, and shared-domain sentinels while keeping the idle fixed point
	// that stops empty-block production (issue #40). Zero by default; v12-era
	// and earlier blocks replay under their own rules. INDEPENDENT gate, like
	// appV7..appV12.
	appV13AppliedHeight int64 // 0 => fork dormant

	// appV14AppliedHeight gates the app-v14 fork (v10.7.0): the symmetric
	// DEACTIVATION of the app-v7 Layer-2 content-validation gate. Once set (> 0),
	// postAppV7Fork returns false for every block AFTER this height, so the
	// content gate — armed by app-v7 — is turned OFF again chain-wide at a future
	// governed height, without retroactively flipping any committed block. The
	// gate is therefore live for exactly the window (appV7AppliedHeight,
	// appV14AppliedHeight]. Zero by default, so every existing chain (none has
	// activated app-v14) keeps the gate live indefinitely and replays
	// byte-identically. INDEPENDENT gate, like appV7..appV13 — NOT part of the
	// v8.x PoE monotonic ladder, and it changes NO AppHash rule (it only toggles
	// the content gate), so snapshot/verify and the FinalizeBlock hash-rule
	// switch are untouched.
	appV14AppliedHeight int64 // 0 => fork dormant (content gate never deactivated)

	// appV15AppliedHeight gates the app-v15 fork (v11): an EMPTY, next-free
	// scaffolding gate. It wires NO new behavior yet — no new tx types, no new
	// AppHash rule, no callsite consumes a v15-specific consensus change. Like
	// appV7..appV14 it is an INDEPENDENT gate, NOT part of the v8.x PoE monotonic
	// ladder. Zero by default, so every existing chain replays byte-identically.
	// Unlike app-v14's deactivation it IS additive/subsuming: postAppV15Fork is
	// OR'd into postAppV8Rules..postAppV11Rules so a skip-ahead-to-15 chain still
	// enforces the lower additive rules. The field/const/predicate/activation arm
	// are wired now so the next behavioral fork only adds rule logic + AppHash handling.
	appV15AppliedHeight int64 // 0 => fork dormant

	// appV16AppliedHeight gates the app-v16 fork (v11.2): the domainless-forget
	// remediation. It enables (a) the OpMemoryDomainRepair governance backfill of
	// legacy memdomain: records, and (b) the hardened deprecation gate (split the
	// domain=="" reject into legacy-vs-unknown; require a domain at submit so the
	// state can't recur). INDEPENDENT/additive gate; strict >, 0 by default, so
	// every existing chain replays byte-identically. Activated via
	// {Name:"app-v16", TargetAppVersion:16}.
	appV16AppliedHeight int64 // 0 => fork dormant

	// appV17AppliedHeight gates the app-v17 fork (v11.5): the memory-lifecycle
	// consensus sprint. It enables (a) TxTypeMemoryReinstate (drives the
	// challenged -> committed transition), (b) the quorum-scaled two-phase
	// challenge (deterministic modify-verb-holder count at challenge execution:
	// <=1 keeps the legacy one-strike deprecate, >=2 parks the memory as
	// `challenged` until a SECOND distinct modify-verb holder confirms or
	// reinstates), (c) the stale vote:* cleanup rider on co-commit
	// squat-reclaim, and (d) deterministic action binding, freshness, and
	// single-use state for delegated agent proofs. INDEPENDENT/additive gate;
	// strict >, 0 by default, so
	// every existing chain replays byte-identically. Activated via
	// {Name:"app-v17", TargetAppVersion:17}.
	appV17AppliedHeight int64 // 0 => fork dormant

	// appV18AppliedHeight gates the app-v18 RBAC administrator override. Once
	// active, an on-chain global admin may grant or revoke domain access without
	// taking ownership of that domain. This is an explicit, auditable override;
	// ordinary agents remain owner/ancestor-owner gated. INDEPENDENT/additive,
	// strict >, and dormant on every existing chain until governance activates
	// {Name:"app-v18", TargetAppVersion:18}.
	appV18AppliedHeight int64 // 0 => fork dormant

	// appV19AppliedHeight gates the app-v19 fork (v11.8): an EMPTY next-free
	// scaffolding gate, structurally identical to app-v15. It wires NO new
	// consensus behavior — no new tx types, no new AppHash rule, and no
	// processTx/FinalizeBlock branch keys off it. Unlike app-v18 (which carries a
	// LIVE admin RBAC override), app-v19 is deliberately behavior-empty on the
	// consensus path; its sole effect is an OFF-consensus read-default flip in
	// web/handler.go gated on IsAppV19ActiveForNextTx. INDEPENDENT/additive gate,
	// strict >, 0 by default, so every existing chain replays byte-identically.
	// postAppV19Fork is OR'd into the lower postAppV<k>Rules helpers purely for
	// skip-ahead subsumption — it is NOT OR'd into postAppV18Rules, so activating
	// app-v19 never lights up app-v18's admin override. Activated via
	// {Name:"app-v19", TargetAppVersion:19}.
	appV19AppliedHeight int64 // 0 => fork dormant

	// appV20AppliedHeight gates the v11.9 domain-scoped quorum foundation.
	// It is independent/additive, strict >, and dormant on every current chain;
	// the activation block is still evaluated under the prior rules. app-v20
	// subsumes the additive v8..v17/v19 rule chain but deliberately does not
	// enable app-v18's independent administrator override. The v11.9 scope
	// transaction/state branches must key off postAppV20Fork, never this field
	// directly, so pre-activation replay remains byte-identical.
	appV20AppliedHeight int64 // 0 => fork dormant

	// appV21AppliedHeight gates corroboration-weighted challenge rounds. The
	// activation itself is the governed policy choice: chains that do not
	// activate app-v21 retain the exact app-v17 lifecycle (one-strike on
	// single-holder domains, two-phase on multi-holder domains). Post-activation,
	// a challenge snapshots the eligible modify-holder electorate and protects
	// only corroborations from that electorate. Strict > keeps the activation
	// block on the legacy rule and historical replay byte-identical.
	appV21AppliedHeight int64 // 0 => fork dormant

	// appV22AppliedHeight gates operator-controlled, consensus-enforced agent
	// capabilities. The activation block remains under app-v21 rules.
	appV22AppliedHeight int64 // 0 => fork dormant

	// appV23AppliedHeight gates root-attested local enrollment, role revisions,
	// and consensus-backed local access groups. The activation block remains
	// under app-v22 rules and v23 semantics start strictly at H+1.
	appV23AppliedHeight int64 // 0 => fork dormant
	// appV24AppliedHeight gates hash-preserving terminal memory lifecycle
	// transitions and strict content-hash binding. The activation block remains
	// under app-v23 rules and v24 semantics start strictly at H+1.
	appV24AppliedHeight int64 // 0 => fork dormant
	// appV25AppliedHeight gates governed adoption of complete historical
	// projection envelopes absent from canonical state. The activation block
	// remains under app-v24 rules and v25 semantics start strictly at H+1.
	appV25AppliedHeight int64 // 0 => fork dormant
	// appV26AppliedHeight gates consensus-backed per-group member authority.
	// The activation block migrates historical groups to explicit read access;
	// v26 mutation/authorization semantics begin strictly at H+1.
	appV26AppliedHeight int64 // 0 => fork dormant
	// appV27AppliedHeight gates author lifecycle authority for compile-time
	// static shared domains and canonical omitted task-status normalization.
	// The activation block remains under app-v26 rules; v27 semantics begin H+1.
	appV27AppliedHeight int64 // 0 => fork dormant
	// appV28AppliedHeight gates the AppHash-covered public-memory commitment
	// and the consensus-side co-commit tombstone rule. The activation block
	// remains under app-v27 rules; v28 semantics begin strictly at H+1.
	appV28AppliedHeight int64 // 0 => fork dormant
	// appV29AppliedHeight gates architecture-independent PoE factor calculation,
	// EWMA mutation, and epoch-weight persistence. The activation block remains
	// under app-v28 arithmetic; v29 semantics begin strictly at H+1.
	appV29AppliedHeight int64 // 0 => fork dormant
	// appV30AppliedHeight gates authenticated lineage and taint consensus state.
	// The activation block remains under app-v29 rules; v30 semantics begin H+1.
	appV30AppliedHeight int64 // 0 => fork dormant
	// appV31AppliedHeight gates invocation-scoped content authority.
	appV31AppliedHeight int64 // 0 => fork dormant
	// appV30WorkTxCount is process-local for one FinalizeBlock execution. It
	// enforces the four-expand-or-cleanup transaction policy limit.
	appV30WorkTxCount uint8
	// appV23GenesisActive is loaded only from the dedicated, AppHash-covered
	// dual-signed genesis activation marker. It is separate from applied-height
	// upgrades because a v23-born chain has no historical activation block.
	appV23GenesisActive bool
	// freshGenesisAppVersion is the authenticated origin version, never an applied upgrade.
	freshGenesisAppVersion uint64

	// retainBlocks, when > 0, is the number of most-recent blocks Commit asks
	// CometBFT to keep: ResponseCommit.RetainHeight = height - retainBlocks
	// (clamped at 0 = keep everything). Pruning is LOCAL and advisory — it never
	// enters consensus state or the AppHash, so nodes may safely disagree on it.
	// Memory content lives in BadgerDB/SQLite, not in old blocks, so pruning old
	// consensus history is safe; the window only needs to cover crash replay and
	// (in quorum mode) peer catch-up + the evidence max-age. Set via
	// SetRetainBlocks from operator config (issue #40).
	retainBlocks int64

	// expectedGovernanceDomain is OFF-consensus local readiness derived from
	// this process's actual CometBFT chain_id. The upgrade auto-voter refuses an
	// app-v20 proposal whose quorum payload names another chain's domain. Socket
	// mode may learn it after the ABCI listener is already live, so the dedicated
	// mutex makes that one-time runtime binding safe against the voter goroutine.
	expectedGovernanceDomainMu sync.RWMutex
	expectedGovernanceDomain   string
	expectedConsensusChainID   string

	// pendingAppV20Finalize is consensus-loop owned. It is non-nil only after a
	// successful post-app-v20 FinalizeBlock and before its matching Commit.
	pendingAppV20Finalize *appV20AtomicFinalize

	// appV20MutationFaultHook is an unexported deterministic unit-test seam.
	// Production instances leave it nil. The scoped store invokes it after every
	// successful typed Badger mutation while the outer transaction is uncommitted.
	appV20MutationFaultHook func(int)

	// Finalize-only bootstrap context. A raw target-20 transaction may select
	// crash-atomic storage before activation, but it must not enable any v20
	// admission rule until authenticated ceremony state is committed.
	appV20StrictFinalize       bool
	appV20FinalizeTxCount      int
	appV20FinalizeBudgetOK     bool
	appV20ProposalBootstrapped bool
}

// v8UpgradeName is the canonical name for the v8.0 activation record. The
// v7.5 watchdog names upgrade plans "app-v<TargetAppVersion>" so the lookup
// must match. Centralised here to keep the fork-gate accessors honest.
const v8UpgradeName = "app-v2"

// v8_2UpgradeName is the canonical name for the v8.2 activation record.
// Same naming discipline as v8UpgradeName: "app-v<TargetAppVersion>".
const v8_2UpgradeName = "app-v3"

// v8_3UpgradeName is the canonical name for the v8.3 activation record.
// Same naming discipline: "app-v<TargetAppVersion>".
const v8_3UpgradeName = "app-v4"

// v8_4UpgradeName is the canonical name for the v8.4 activation record.
// Same naming discipline: "app-v<TargetAppVersion>".
const v8_4UpgradeName = "app-v5"

// v8_5UpgradeName is the canonical name for the v8.5 / app-v6 activation
// record. Same naming discipline: "app-v<TargetAppVersion>".
const v8_5UpgradeName = "app-v6"

// appV7UpgradeName is the canonical activation-record name for the
// content-validator (Layer-2 schema gate) fork. Same naming discipline:
// "app-v<TargetAppVersion>". This fork is an INDEPENDENT feature gate and is
// deliberately NOT part of the v8.x PoE monotonic chain.
const appV7UpgradeName = "app-v7"

// appV8UpgradeName is the canonical activation-record name for the app-v8
// fork (UpgradePropose routed through 2/3 governance quorum). Same naming
// discipline: "app-v<TargetAppVersion>". Like app-v7, this is an INDEPENDENT
// feature gate, deliberately NOT part of the v8.x PoE monotonic chain — it
// changes the upgrade-proposal handler, which is orthogonal to the PoE ladder.
const appV8UpgradeName = "app-v8"

// appV9UpgradeName is the canonical activation-record name for the app-v9 fork
// (v9.1: consensus-path nonce enforcement + admin self-grant downgrade). Same
// naming discipline: "app-v<TargetAppVersion>". Like app-v7/app-v8, an
// INDEPENDENT feature gate, deliberately NOT part of the v8.x PoE monotonic
// chain. Governance-only — the watchdog target stays at 6, so app-v9 only
// activates via an explicit governance plan {Name:"app-v9", TargetAppVersion:9}.
const appV9UpgradeName = "app-v9"

// appV10UpgradeName is the canonical activation-record name for the app-v10 fork
// (v9.2: corroboration integrity guard + on-chain author field). Same naming
// discipline. Like app-v7/v8/v9, an INDEPENDENT feature gate, NOT part of the
// v8.x PoE monotonic chain. Governance-only — the watchdog target stays at 6.
const appV10UpgradeName = "app-v10"

// appV11UpgradeName is the canonical activation-record name for the app-v11 fork
// (v10.0: deterministic genesis chain-admin + consensus-path SQL-admin-bootstrap
// disable). Same naming discipline. Like app-v7/v8/v9/v10, an INDEPENDENT feature
// gate, NOT part of the v8.x PoE monotonic chain. Governance-only — the watchdog
// target stays at 6, so app-v11 activates only via an explicit governance plan
// {Name:"app-v11", TargetAppVersion:11}.
const appV11UpgradeName = "app-v11"

// appV12UpgradeName is the canonical activation-record name for the app-v12 fork
// (issue #40: AppHash excludes the volatile state: keys so an idle chain reaches
// a hash fixed point and CometBFT stops forcing empty proof blocks). Same naming
// discipline. Like app-v7..v11, an INDEPENDENT feature gate, NOT part of the
// v8.x PoE monotonic chain. Governance-only — the watchdog target stays at 6, so
// app-v12 activates only via an explicit governance plan {Name:"app-v12",
// TargetAppVersion:12}.
const appV12UpgradeName = "app-v12"

// appV13UpgradeName is the canonical activation-record name for the app-v13
// fork (v10.5.1: the corrected narrow-exclusion AppHash rule superseding
// app-v12's flawed whole-prefix exclusion — see ComputeAppHashExcludingBookkeeping).
// Same naming discipline. Like app-v7..v12, an INDEPENDENT feature gate, NOT
// part of the v8.x PoE monotonic chain. Governance-activated — auto-proposed
// on personal nodes by the v10.5.1 watchdog auto-advance, or manually via
// {Name:"app-v13", TargetAppVersion:13}.
const appV13UpgradeName = "app-v13"

// appV14UpgradeName is the canonical activation-record name for the app-v14
// fork (v10.7.0: the symmetric DEACTIVATION of the app-v7 content-validation
// gate). Same naming discipline. Like app-v7..v13, an INDEPENDENT feature gate,
// NOT part of the v8.x PoE monotonic chain. Governance-activated on quorum
// clusters via {Name:"app-v14", TargetAppVersion:14}; on personal nodes the
// v10.5.1 auto-advance ladder reaches it once the binary supports it — harmless
// there because a stock build wires no content-validator registry, so app-v7's
// gate was always inert and app-v14 merely records its (no-op) deactivation.
const appV14UpgradeName = "app-v14"

// appV15UpgradeName is the canonical activation-record name for the app-v15
// fork (v11: EMPTY next-free scaffolding gate — wires no new behavior yet).
// INDEPENDENT feature gate, NOT part of the v8.x PoE monotonic chain.
// Governance-activated via {Name:"app-v15", TargetAppVersion:15}; the name is
// validated purely as CanonicalUpgradeName(15) == "app-v15" — no allowlist.
// On personal nodes the auto-advance ladder reaches it once the binary supports
// it — harmless because the gate is empty (a governance activation with zero
// behavior/AppHash change).
const appV15UpgradeName = "app-v15"

// appV16UpgradeName is the canonical activation-record name for the app-v16 fork
// (v11.2 domainless-forget remediation). Governance-activated via
// {Name:"app-v16", TargetAppVersion:16}; validated purely as
// CanonicalUpgradeName(16) == "app-v16" — no allowlist.
const appV16UpgradeName = "app-v16"

// appV17UpgradeName is the canonical activation-record name for the app-v17
// fork (v11.5 memory-lifecycle sprint: TxTypeMemoryReinstate + quorum-scaled
// two-phase challenge + stale-vote cleanup rider + delegated agent-proof
// action binding/freshness/single-use enforcement). Governance-activated via
// {Name:"app-v17", TargetAppVersion:17}; validated purely as
// CanonicalUpgradeName(17) == "app-v17" — no allowlist.
const appV17UpgradeName = "app-v17"

// appV18UpgradeName activates the global-admin domain-access override used by
// CEREBRUM for explicit local-agent assignments. Ownership and authorship are
// unchanged; only grant/revoke authorization gains an admin path.
const appV18UpgradeName = "app-v18"

// appV19UpgradeName is the canonical activation-record name for the app-v19
// fork (v11.8: EMPTY next-free scaffolding gate — wires no new consensus
// behavior). Like app-v15, this is an INDEPENDENT feature gate, NOT part of the
// v8.x PoE monotonic chain. Governance-activated via {Name:"app-v19",
// TargetAppVersion:19}; validated purely as CanonicalUpgradeName(19) ==
// "app-v19" — no allowlist. On personal nodes the auto-advance ladder reaches
// it once the binary supports it — harmless because the gate is empty (a
// governance activation with zero consensus behavior/AppHash change). Its only
// effect is off-consensus: the local-agents-default-READ flip in
// web/handler.go, gated on IsAppV19ActiveForNextTx.
const appV19UpgradeName = "app-v19"

// appV20UpgradeName is the canonical activation-record name for the v11.9
// domain-scoped quorum foundation. It is the next independent fork after the
// behavior-empty app-v19 gate and must not reuse app-v18, whose activation has
// a separate live RBAC-administrator effect.
const appV20UpgradeName = "app-v20"

// appV21UpgradeName is the canonical governed activation for
// corroboration-weighted challenge rounds.
const appV21UpgradeName = "app-v21"

const appV22UpgradeName = "app-v22"
const appV23UpgradeName = "app-v23"
const appV24UpgradeName = "app-v24"
const appV25UpgradeName = "app-v25"
const appV26UpgradeName = "app-v26"
const appV27UpgradeName = "app-v27"
const appV28UpgradeName = "app-v28"
const appV29UpgradeName = "app-v29"
const appV30UpgradeName = "app-v30"

const appV31UpgradeName = "app-v31"

// governanceDelegationDomainStateKey holds the stable, consensus-derived
// domain that post-app-v20 governance authorizations must sign. It is approved
// inside the app-v20 upgrade proposal and materialized exactly at activation,
// so consensus never depends on a per-process CometBFT chain-id setting.
const governanceDelegationDomainStateKey = consensuskeys.GovernanceDelegationDomainV20

// appV20LegacyResourceAuditStateKey is written only after an authenticated,
// registered admin's target-20 UpgradePropose has completed the exhaustive
// legacy resource audit. Once present, the atomic predicate keeps every later
// pre-activation block resource-limited, so the audited invariant cannot be
// invalidated by a lexicographically earlier new key.
const appV20LegacyResourceAuditStateKey = "appv20_legacy_resource_audit_complete_v1"

var appV20LegacyResourceAuditValue = []byte("complete-v1")

func isCanonicalAppV20CeremonyDomain(encoded string) bool {
	domain, err := hex.DecodeString(encoded)
	return err == nil && len(domain) == sha256.Size && hex.EncodeToString(domain) == encoded
}

// isAppV20CeremonyUpgrade distinguishes the v11.9 activation ceremony from a
// legacy proposal that merely used the previously-unreserved numeric target
// 20. v11.8 encoded no GovernanceDomain and accepted arbitrary future target
// versions into upgrade governance. Only the exact canonical triple is the
// v11.9 ceremony tag. Empty, malformed, non-canonical, differently named, and
// otherwise trailing-domain target-20 payloads remain on the historical path
// forever so genesis replay cannot reclassify a previously valid transaction.
func isAppV20CeremonyUpgrade(name string, targetAppVersion uint64, governanceDomain string) bool {
	return name == appV20UpgradeName &&
		targetAppVersion == 20 &&
		isCanonicalAppV20CeremonyDomain(governanceDomain)
}

func isAppV20CeremonyProposal(proposal *governance.ProposalState) bool {
	if proposal == nil || proposal.Operation != governance.OpUpgrade {
		return false
	}
	var payload UpgradeProposalPayload
	if err := json.Unmarshal(proposal.Payload, &payload); err != nil {
		return false
	}
	return proposal.TargetID == appV20UpgradeName &&
		isAppV20CeremonyUpgrade(payload.Name, payload.TargetAppVersion, payload.GovernanceDomain)
}

func isAppV20CeremonyPlan(plan *store.UpgradePlanRecord) bool {
	return plan != nil && isAppV20CeremonyUpgrade(plan.Name, plan.TargetAppVersion, plan.GovernanceDomain)
}

// postV8Fork is the consensus-side fork-gate predicate. Use it inside
// processTx and other height-aware paths. Strict greater-than mirrors
// CometBFT's "applied at H+1" semantic — the fork takes effect on the
// block immediately following the activation block.
func (app *SageApp) postV8Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.v8AppliedHeight > 0 && height > app.v8AppliedHeight
}

// IsPostV8Fork is the off-consensus accessor used by REST handlers and
// other callers that don't carry a deterministic block height. It reads
// the cached AppState.Height — sufficient for advisory access checks
// outside the consensus pipeline.
func (app *SageApp) IsPostV8Fork() bool {
	app.runtimeViewMu.RLock()
	defer app.runtimeViewMu.RUnlock()
	return app.isPostV8ForkForCommittedState()
}

func (app *SageApp) isPostV8ForkForCommittedState() bool {
	return app.state != nil && app.postV8Fork(app.state.Height)
}

// refreshV8Fork populates v8AppliedHeight from the persisted upgrade
// audit trail. Called on boot (so a node restarting on a post-fork chain
// picks up the gate without waiting for activation) and after the
// activation block in FinalizeBlock.
func (app *SageApp) refreshV8Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(v8UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", v8UpgradeName).Msg("read v8 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.v8AppliedHeight = rec.AppliedHeight
}

// recordV8Branch increments the sage_fork_branch_total counter so
// operators can confirm a chain has flipped post-fork on the same
// dashboard that tracks tx volume. Called from every fork-gated
// consensus handler (HasAccessMultiOrg's consensus callers, the
// processAccessGrant gate, and processDomainReassign).
func recordV8Branch(postFork bool) {
	branch := "pre"
	if postFork {
		branch = "post"
	}
	metrics.ForkBranchTotal.WithLabelValues("v8", branch).Inc()
}

// postV8_2Fork is the consensus-side fork-gate predicate for the v8.2
// PoE-weighted quorum activation. Strict greater-than mirrors postV8Fork
// (and CometBFT's "applied at H+1" semantic): the activation block H_act
// itself still runs the pre-fork branch so the only AppHash delta at
// H_act is the MarkUpgradeApplied write. Quorum decisions on H > H_act
// consult the persisted poew:<id> weights (with bootstrap fallback for
// validators whose entry is missing).
func (app *SageApp) postV8_2Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.v8_2AppliedHeight > 0 && height > app.v8_2AppliedHeight
}

// refreshV8_2Fork populates v8_2AppliedHeight from the persisted upgrade
// audit trail. Called on boot (so a node restarting on a post-fork chain
// picks up the gate without waiting for activation) and after the
// activation block in FinalizeBlock.
func (app *SageApp) refreshV8_2Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(v8_2UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", v8_2UpgradeName).Msg("read v8.2 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.v8_2AppliedHeight = rec.AppliedHeight
}

// recordV8_2Branch is the v8.2 sibling of recordV8Branch. Same metric
// name (sage_fork_branch_total) with fork="v8.2" so dashboards can plot
// the two activations side by side.
func recordV8_2Branch(postFork bool) {
	branch := "pre"
	if postFork {
		branch = "post"
	}
	metrics.ForkBranchTotal.WithLabelValues("v8.2", branch).Inc()
}

// postV8_3Fork is the consensus-side fork-gate predicate for the v8.3
// PoE-signal activation (verdict-correctness EWMA accuracy + real
// corroboration count + 56-byte vstats: records). Strict greater-than
// mirrors postV8_2Fork: the activation block H_act itself still runs the
// pre-fork branch (Phase-1 accuracy/corroboration, 24-byte vstats writes,
// no verdict-match crediting) so the only AppHash delta at H_act is the
// MarkUpgradeApplied write. Blocks H > H_act feed the real signals.
func (app *SageApp) postV8_3Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.v8_3AppliedHeight > 0 && height > app.v8_3AppliedHeight
}

// refreshV8_3Fork populates v8_3AppliedHeight from the persisted upgrade
// audit trail. Called on boot (so a node restarting on a post-fork chain
// picks up the gate without waiting for activation) and after the
// activation block in FinalizeBlock.
func (app *SageApp) refreshV8_3Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(v8_3UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", v8_3UpgradeName).Msg("read v8.3 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.v8_3AppliedHeight = rec.AppliedHeight
}

// recordV8_3Branch is the v8.3 sibling of recordV8_2Branch. Same metric
// name (sage_fork_branch_total) with fork="v8.3" so dashboards can plot
// all three activations side by side.
func recordV8_3Branch(postFork bool) {
	branch := "pre"
	if postFork {
		branch = "post"
	}
	metrics.ForkBranchTotal.WithLabelValues("v8.3", branch).Inc()
}

// postV8_4Fork is the consensus-side fork-gate predicate for the v8.4
// Domain-factor activation (memdomain:<id> writes at submit, per-domain
// verdict-correctness EWMA in vstats_domain:<v>:<D>, and domain-conditional
// quorum weight). Strict greater-than mirrors postV8_3Fork: the activation
// block H_act itself still runs the pre-fork branch (no memdomain: write, no
// per-domain crediting, neutral-domain quorum) so the only AppHash delta at
// H_act is the MarkUpgradeApplied write. Blocks H > H_act enable the domain
// signal.
func (app *SageApp) postV8_4Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.v8_4AppliedHeight > 0 && height > app.v8_4AppliedHeight
}

// refreshV8_4Fork populates v8_4AppliedHeight from the persisted upgrade
// audit trail. Called on boot (so a node restarting on a post-fork chain
// picks up the gate without waiting for activation) and after the
// activation block in FinalizeBlock.
func (app *SageApp) refreshV8_4Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(v8_4UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", v8_4UpgradeName).Msg("read v8.4 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.v8_4AppliedHeight = rec.AppliedHeight
}

// recordV8_4Branch is the v8.4 sibling of recordV8_3Branch. Same metric
// name (sage_fork_branch_total) with fork="v8.4" so dashboards can plot
// all four activations side by side.
func recordV8_4Branch(postFork bool) {
	branch := "pre"
	if postFork {
		branch = "post"
	}
	metrics.ForkBranchTotal.WithLabelValues("v8.4", branch).Inc()
}

// postV8_5Fork is the consensus-side fork-gate predicate for the v8.5 / app-v6
// upgrade-machinery hardening (processUpgradePropose canonical-name + version-
// regression guards, processUpgradeRevert rejection). Strict greater-than
// mirrors postV8_4Fork: the activation block H_act itself still runs the
// pre-fork branch (lenient propose, no-op revert stub) so the only AppHash
// delta at H_act is the MarkUpgradeApplied write. Blocks H > H_act enforce the
// guards.
func (app *SageApp) postV8_5Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.v8_5AppliedHeight > 0 && height > app.v8_5AppliedHeight
}

// refreshV8_5Fork populates v8_5AppliedHeight from the persisted upgrade
// audit trail. Called on boot (so a node restarting on a post-fork chain
// picks up the gate without waiting for activation) and after the
// activation block in FinalizeBlock.
func (app *SageApp) refreshV8_5Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(v8_5UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", v8_5UpgradeName).Msg("read v8.5 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.v8_5AppliedHeight = rec.AppliedHeight
}

// postAppV7Fork is the consensus-side fork-gate predicate for the
// content-validator (Layer-2 schema gate) activation. Strict greater-than
// mirrors postV8_5Fork: the activation block H_act itself still runs the
// pre-fork branch (gate dormant) so the only AppHash delta at H_act is the
// MarkUpgradeApplied write. The gate only ever runs when this returns true
// AND contentValidators != nil.
//
// app-v14 adds the symmetric DEACTIVATION boundary: once app-v14 is active the
// gate turns OFF again for heights past the app-v14 activation height, so the
// gate is live for exactly the window (appV7AppliedHeight, appV14AppliedHeight].
func (app *SageApp) postAppV7Fork(height int64) bool {
	if app.postAppV23GenesisRules(height) {
		// app-v14 permanently deactivated this superseded content-validator
		// gate. A v23-born chain must never briefly resurrect it.
		return false
	}
	if app.appV7AppliedHeight == 0 || height <= app.appV7AppliedHeight {
		return false // pre-app-v7, or the activation block itself: gate dormant.
	}
	// Content-validator gate DEACTIVATION (app-v14). Strict > mirrors the
	// activation boundary above: the deactivation block H2 itself still runs
	// gated (height <= H2) so its only AppHash delta is the MarkUpgradeApplied
	// write, and enforcement stops at H2+1. Inert on every chain that has not
	// activated app-v14 (appV14AppliedHeight == 0), so all existing history
	// replays byte-identically. Replay-safe by construction: the live window is a
	// pure function of two committed activation heights, re-derived identically
	// on every replica from the upgrade audit trail.
	if app.appV14AppliedHeight > 0 && height > app.appV14AppliedHeight {
		return false
	}
	return true
}

// refreshAppV7Fork populates appV7AppliedHeight from the persisted
// upgrade audit trail. Called on boot (so a node restarting on a post-fork
// chain picks up the gate without waiting for activation) and after the
// activation block in FinalizeBlock.
func (app *SageApp) refreshAppV7Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(appV7UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", appV7UpgradeName).Msg("read app-v7 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.appV7AppliedHeight = rec.AppliedHeight
}

// postAppV8Fork is the consensus-side fork-gate predicate for the app-v8
// activation (UpgradePropose routed through 2/3 governance quorum). Strict
// greater-than mirrors postAppV7Fork: the activation block H_act itself still
// runs the pre-fork branch (gate dormant), so the propose that SEEDED app-v8
// — which ran at some height < H_act while this returned false — self-activates
// via the old path, avoiding any chicken-and-egg. Post-activation, every later
// UpgradePropose routes through governance.
func (app *SageApp) postAppV8Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.appV8AppliedHeight > 0 && height > app.appV8AppliedHeight
}

// refreshAppV8Fork populates appV8AppliedHeight from the persisted upgrade
// audit trail. Called on boot (so a node restarting on a post-fork chain picks
// up the gate without waiting for activation) and after the activation block in
// FinalizeBlock. Returns nil-record on every existing chain (no "app-v8" record
// has ever been written), so the gate stays dormant and replay is unaffected.
func (app *SageApp) refreshAppV8Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(appV8UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", appV8UpgradeName).Msg("read app-v8 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.appV8AppliedHeight = rec.AppliedHeight
}

// recordAppV8Branch records which branch (pre/post app-v8) processUpgradePropose
// took, as a Prometheus counter for the fork-activation dashboard. Metrics do
// NOT enter the AppHash (ComputeAppHash reads BadgerDB only), so this is purely
// observational and never affects replay.
func recordAppV8Branch(postFork bool) {
	branch := "pre"
	if postFork {
		branch = "post"
	}
	metrics.ForkBranchTotal.WithLabelValues("app-v8", branch).Inc()
}

// postAppV9Fork is the consensus-side fork-gate predicate for the app-v9
// activation (v9.1: consensus-path nonce enforcement + admin self-grant
// downgrade). Strict greater-than mirrors postAppV8Fork: the activation block
// itself still runs the pre-fork branches, and every existing chain (none has
// activated app-v9) returns false, so historical blocks replay byte-identically.
func (app *SageApp) postAppV9Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.appV9AppliedHeight > 0 && height > app.appV9AppliedHeight
}

// postAppV10Fork is the consensus-side fork-gate predicate for the app-v10
// activation (v9.2: corroboration integrity guard + on-chain author field).
// Strict greater-than mirrors the other gates; every existing chain (none has
// activated app-v10) returns false, so historical blocks replay byte-identically.
func (app *SageApp) postAppV10Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.appV10AppliedHeight > 0 && height > app.appV10AppliedHeight
}

// postAppV11Fork is the consensus-side fork-gate predicate for the app-v11
// activation (v10.0: deterministic genesis chain-admin + SQL-admin-bootstrap
// disable). Strict greater-than mirrors the other gates; every existing chain
// (none has activated app-v11) returns false, so historical blocks replay
// byte-identically.
func (app *SageApp) postAppV11Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.appV11AppliedHeight > 0 && height > app.appV11AppliedHeight
}

// postAppV12Fork is the consensus-side fork-gate predicate for the app-v12
// activation (issue #40: state:-key exclusion from the AppHash). Strict
// greater-than mirrors the other gates — the activation block H_act itself is
// still hashed under the pre-fork rule, so the MarkUpgradeApplied write at
// H_act lands in a hash every pre-upgrade replica can reproduce; the new rule
// takes effect at H_act+1. Every existing chain (none has activated app-v12)
// returns false, so historical blocks replay byte-identically.
func (app *SageApp) postAppV12Fork(height int64) bool {
	return app.appV12AppliedHeight > 0 && height > app.appV12AppliedHeight
}

// postAppV13Fork is the consensus-side fork-gate predicate for the app-v13
// activation (v10.5.1: the corrected narrow-exclusion AppHash rule). Strict
// greater-than mirrors the other gates — the activation block H_act itself is
// still hashed under whatever rule was previously in force (v12-broad on an
// upgraded chain, legacy on a skip-ahead chain), so every pre-upgrade replica
// reproduces it; the narrow rule takes effect at H_act+1.
func (app *SageApp) postAppV13Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.appV13AppliedHeight > 0 && height > app.appV13AppliedHeight
}

// postAppV15Fork is the consensus-side fork-gate predicate for the app-v15
// activation (v11: EMPTY next-free scaffolding gate). Strict greater-than mirrors
// the other additive gates — the activation block itself is NOT past-fork, so it
// commits under the pre-fork rules and replay is boundary-safe. app-v15 wires no
// AppHash rule and no callsite keys off this directly today; it is OR'd into
// postAppV8Rules..postAppV11Rules purely for skip-ahead subsumption safety. Every
// existing chain (none has activated app-v15) returns false, so historical blocks
// replay byte-identically. (Template: postAppV13Fork — app-v14 has no predicate,
// it is a deactivation embedded in postAppV7Fork.)
func (app *SageApp) postAppV15Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.appV15AppliedHeight > 0 && height > app.appV15AppliedHeight
}

// postAppV16Fork is the consensus-side fork-gate predicate for app-v16 (v11.2:
// domainless-forget remediation — OpMemoryDomainRepair backfill + hardened
// deprecation gate). Strict greater-than mirrors the other additive gates so the
// activation block itself commits under pre-fork rules and replay is boundary-safe.
// Every existing chain (none has activated app-v16) returns false, so historical
// blocks replay byte-identically. (Template: postAppV15Fork.)
func (app *SageApp) postAppV16Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.appV16AppliedHeight > 0 && height > app.appV16AppliedHeight
}

// postAppV17Fork is the consensus-side fork-gate predicate for app-v17 (v11.5:
// TxTypeMemoryReinstate + quorum-scaled two-phase challenge + stale-vote
// cleanup rider + delegated-proof hardening). Strict greater-than mirrors the
// activation block itself commits under pre-fork rules and replay is
// boundary-safe. Every existing chain (none has activated app-v17) returns
// false, so historical blocks replay byte-identically. (Template: postAppV16Fork.)
func (app *SageApp) postAppV17Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.appV17AppliedHeight > 0 && height > app.appV17AppliedHeight
}

// postAppV18Fork is the consensus-side boundary for the administrator RBAC
// override. The activation block retains v17 behavior; v18 starts at H+1.
func (app *SageApp) postAppV18Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.appV18AppliedHeight > 0 && height > app.appV18AppliedHeight
}

// postAppV19Fork is the consensus-side fork-gate predicate for app-v19 (v11.8:
// EMPTY next-free scaffolding gate). Strict greater-than mirrors the other
// additive gates so the activation block itself commits under pre-fork rules and
// replay is boundary-safe. app-v19 wires no AppHash rule and no processTx branch
// keys off this directly; it is OR'd into the lower postAppV<k>Rules helpers
// purely for skip-ahead subsumption safety (but NOT into postAppV18Rules, so it
// never enables app-v18's admin override). Every existing chain (none has
// activated app-v19) returns false, so historical blocks replay byte-identically.
// (Template: postAppV15Fork — the empty scaffolding gate, NOT postAppV18Fork.)
func (app *SageApp) postAppV19Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.appV19AppliedHeight > 0 && height > app.appV19AppliedHeight
}

// postAppV20Fork is the consensus-side boundary for the v11.9 scoped-quorum
// rules. It is strict so the applied-upgrade record is committed under the
// previous rule set and all replicas begin the new behavior at H+1.
func (app *SageApp) postAppV20Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.appV20AppliedHeight > 0 && height > app.appV20AppliedHeight
}

// postAppV21Fork is the consensus boundary for corroboration-weighted
// challenge rounds. The activation block retains app-v17 behavior; app-v21
// starts at H+1.
func (app *SageApp) postAppV21Fork(height int64) bool {
	return app.postAppV23GenesisRules(height) ||
		app.appV21AppliedHeight > 0 && height > app.appV21AppliedHeight
}

// postAppV17Rules reports whether app-v17's consensus rules are in force at
// this height. app-v18 subsumes those additive rules on a skip-ahead chain;
// historical blocks still collapse to exactly their original gate.
//
// (TxTypeMemoryReinstate + quorum-scaled challenge + delegated-proof
// hardening) in this same sprint.
//
//nolint:unused // C1 mints the empty gate; the first callsites land with C2/C3
func (app *SageApp) postAppV17Rules(height int64) bool {
	return app.postAppV17Fork(height) || app.postAppV18Fork(height) || app.postAppV19Fork(height) || app.postAppV20Fork(height) || app.postAppV21Fork(height) || app.postAppV22Fork(height) || app.postAppV23Fork(height)
}

func (app *SageApp) postAppV18Rules(height int64) bool {
	return app.postAppV18Fork(height)
}

// postAppV19Rules reports whether app-v19's consensus rules are in force at this
// height. app-v19 is behavior-EMPTY on the consensus path (like app-v15's empty
// gate), so this is exactly postAppV19Fork today; it exists as a named helper so
// the NEXT independent fork can OR itself in here without touching every callsite,
// mirroring postAppV15Rules/postAppV18Rules. NOTE: app-v19 is deliberately NOT
// OR'd into postAppV18Rules — activating app-v19 must never enable app-v18's live
// admin RBAC override; the subsumption chain runs v19 -> v8..v17/v15/v16 only.
//
//nolint:unused // behavior-empty gate; no consensus callsite reads it (D adds zero processTx branch)
func (app *SageApp) postAppV19Rules(height int64) bool {
	return app.postAppV19Fork(height) || app.postAppV20Fork(height) || app.postAppV21Fork(height) || app.postAppV22Fork(height) || app.postAppV23Fork(height)
}

// IsAppV17ActiveForNextTx is the REST-side transaction-construction accessor.
// After FinalizeBlock(H_activation), state.Height and appV17AppliedHeight both
// equal H_activation; a transaction broadcast then can first execute at H+1,
// where the strict consensus gate is active. Evaluate the canonical rule
// predicate at that next executable height rather than duplicating its fork
// list here: skip-ahead activations (including app-v19 without app-v17/v18)
// must construct exactly the envelope FinalizeBlock will require.
func (app *SageApp) IsAppV17ActiveForNextTx() bool {
	app.runtimeViewMu.RLock()
	defer app.runtimeViewMu.RUnlock()
	return app.isAppV17ActiveForNextTx()
}

func (app *SageApp) isAppV17ActiveForNextTx() bool {
	if app.state == nil {
		return false
	}
	return app.postAppV17Rules(app.state.Height + 1)
}

// IsAppV18ActiveForNextTx is the dashboard-side readiness accessor for an
// explicit administrator access override broadcast after the activation block.
func (app *SageApp) IsAppV18ActiveForNextTx() bool {
	app.runtimeViewMu.RLock()
	defer app.runtimeViewMu.RUnlock()
	return app.isAppV18ActiveForNextTx()
}

func (app *SageApp) isAppV18ActiveForNextTx() bool {
	return app.state != nil && app.postAppV18Rules(app.state.Height+1)
}

// IsAppV19ActiveForNextTx is the off-consensus readiness accessor for the
// app-v19 fork. After FinalizeBlock(H_activation), state.Height and
// appV19AppliedHeight both equal H_activation, so this reports true immediately
// at the activation block (>=), whereas the strict consensus gate postAppV19Fork
// (>) only turns true at H+1. app-v19 has no consensus behavior, so the only
// consumer is web/handler.go's local-agents-default-READ flip (DashboardHandler
// .AppV19ActiveFn).
func (app *SageApp) IsAppV19ActiveForNextTx() bool {
	app.runtimeViewMu.RLock()
	defer app.runtimeViewMu.RUnlock()
	return app.isAppV19ActiveForNextTx()
}

func (app *SageApp) isAppV19ActiveForNextTx() bool {
	return app.state != nil && app.postAppV19Rules(app.state.Height+1)
}

// IsAppV20ActiveForNextTx is the construction-side gate for v11.9 scope
// governance. It flips immediately after the activation block commits, so REST,
// MCP, and CEREBRUM do not submit op==8 while consensus still treats it as the
// historical inert unknown operation.
func (app *SageApp) IsAppV20ActiveForNextTx() bool {
	app.runtimeViewMu.RLock()
	defer app.runtimeViewMu.RUnlock()
	return app.isAppV20ActiveForNextTx()
}

func (app *SageApp) isAppV20ActiveForNextTx() bool {
	return app.state != nil && app.postAppV20Fork(app.state.Height+1)
}

// postAppV16Rules reports whether app-v16's consensus rules are in force at this
// height. Same subsumption logic as the gates below it: app-v16's rules are
// active whenever app-v16 OR any higher independent gate (app-v17) is, so a
// skip-ahead-to-17 chain still enforces the domainless-forget remediation.
// Collapses to exactly postAppV16Fork on every existing chain
// (appV17AppliedHeight==0), so historical blocks replay byte-identically.
func (app *SageApp) postAppV16Rules(height int64) bool {
	return app.postAppV16Fork(height) || app.postAppV17Fork(height) || app.postAppV18Fork(height) || app.postAppV19Fork(height) || app.postAppV20Fork(height) || app.postAppV21Fork(height) || app.postAppV22Fork(height) || app.postAppV23Fork(height)
}

// shouldRecordMemoryDomain reports whether a successful submit must persist its
// memdomain:<id> record. v8.4 introduced that record for domain-weighted PoE,
// while app-v16 independently made a non-empty domain mandatory so newly
// submitted memories can always pass the challenge/forget authorization gate.
// app-v17 subsumes app-v16, including on a skip-ahead chain whose v8.4 gate is
// intentionally still dormant. Keeping this as a narrow write predicate avoids
// activating v8.4's unrelated weighting and terminal-resubmit rules.
func (app *SageApp) shouldRecordMemoryDomain(height int64) bool {
	return app.postV8_4Fork(height) || app.postAppV16Rules(height)
}

// postAppV8Rules reports whether app-v8's consensus rules (consensus-path
// signature verification + quorum/admin-gated upgrade governance) are in force
// at this height. app-v7/v8/v9/v10 are INDEPENDENT gates — governance MAY
// skip-activate a higher one without the lower, because the upgrade-propose
// regression guard only checks target > currentAppVersion(), and
// reconcilePoEForkMonotonicity excludes these gates. But a HIGHER app version
// SUBSUMES the lower's rules: a chain that reports version 10 must still enforce
// app-v8's quorum-gated upgrades and sig-verification. So app-v8's rules are
// active whenever app-v8 OR any higher independent gate (app-v9, app-v10) is.
// Every callsite that gates an app-v8 rule MUST use this, not postAppV8Fork alone
// — otherwise a skip-ahead chain silently drops the rule while advertising the
// higher version (the skip-ahead class of bug). On every existing chain the
// higher gates are 0, so this collapses to exactly postAppV8Fork and historical
// blocks replay byte-identically.
func (app *SageApp) postAppV8Rules(height int64) bool {
	return app.postAppV8Fork(height) || app.postAppV9Fork(height) || app.postAppV10Fork(height) || app.postAppV11Fork(height) || app.postAppV12Fork(height) || app.postAppV13Fork(height) || app.postAppV15Fork(height) || app.postAppV16Fork(height) || app.postAppV17Fork(height) || app.postAppV18Fork(height) || app.postAppV19Fork(height) || app.postAppV20Fork(height) || app.postAppV21Fork(height) || app.postAppV22Fork(height) || app.postAppV23Fork(height)
}

// postAppV9Rules reports whether app-v9's consensus rules (consensus-path
// nonce/replay enforcement + admin self-grant downgrade) are in force at this
// height. Same subsumption logic as postAppV8Rules: app-v9's rules are active
// whenever app-v9 OR any higher independent gate (app-v10, app-v11) is, so an
// app-v10/v11-without-app-v9 chain still enforces them. Collapses to exactly
// postAppV9Fork on every existing chain (appV10/appV11AppliedHeight==0), so replay
// is byte-identical.
func (app *SageApp) postAppV9Rules(height int64) bool {
	return app.postAppV9Fork(height) || app.postAppV10Fork(height) || app.postAppV11Fork(height) || app.postAppV12Fork(height) || app.postAppV13Fork(height) || app.postAppV15Fork(height) || app.postAppV16Fork(height) || app.postAppV17Fork(height) || app.postAppV18Fork(height) || app.postAppV19Fork(height) || app.postAppV20Fork(height) || app.postAppV21Fork(height) || app.postAppV22Fork(height) || app.postAppV23Fork(height)
}

// postAppV10Rules reports whether app-v10's consensus rules (corroboration
// integrity guard + on-chain memory author) are in force at this height. Same
// subsumption logic: app-v10's rules are active whenever app-v10 OR any higher
// independent gate (app-v11) is, so an app-v11-without-app-v10 chain still
// enforces them. Collapses to exactly postAppV10Fork on every existing chain
// (appV11AppliedHeight==0), so historical blocks replay byte-identically. Added
// when app-v11 landed — app-v10 was the highest fork until then and needed no
// subsumption helper.
func (app *SageApp) postAppV10Rules(height int64) bool {
	return app.postAppV10Fork(height) || app.postAppV11Fork(height) || app.postAppV12Fork(height) || app.postAppV13Fork(height) || app.postAppV15Fork(height) || app.postAppV16Fork(height) || app.postAppV17Fork(height) || app.postAppV18Fork(height) || app.postAppV19Fork(height) || app.postAppV20Fork(height) || app.postAppV21Fork(height) || app.postAppV22Fork(height) || app.postAppV23Fork(height)
}

// postAppV11Rules reports whether app-v11's consensus rules (the per-node
// SQL-admin-bootstrap disable, #36) are in force at this height. Same
// subsumption logic as the gates below it: app-v11's rules are active whenever
// app-v11 OR any higher independent gate (app-v12) is, so an
// app-v12-without-app-v11 chain still enforces them. Collapses to exactly
// postAppV11Fork on every existing chain (appV12AppliedHeight==0), so
// historical blocks replay byte-identically.
func (app *SageApp) postAppV11Rules(height int64) bool {
	return app.postAppV11Fork(height) || app.postAppV12Fork(height) || app.postAppV13Fork(height) || app.postAppV15Fork(height) || app.postAppV16Fork(height) || app.postAppV17Fork(height) || app.postAppV18Fork(height) || app.postAppV19Fork(height) || app.postAppV20Fork(height) || app.postAppV21Fork(height) || app.postAppV22Fork(height) || app.postAppV23Fork(height)
}

// postAppV12Rules reports whether app-v12's consensus rule (the FLAWED
// whole-prefix state: AppHash exclusion, issue #40) is in force at this
// height. DELIBERATELY NOT subsumed by app-v13: the hash rules are mutually
// exclusive REPLACEMENTS, not additive rules — when app-v13 is active the
// narrow rule supersedes this one. FinalizeBlock checks postAppV13Rules
// FIRST, so this helper only ever selects the broad rule on a chain (or a
// replayed height range) where v12 activated but v13 has not yet — exactly
// the v12-era blocks that must replay byte-identically.
func (app *SageApp) postAppV12Rules(height int64) bool {
	return app.postAppV12Fork(height)
}

// postAppV13Rules reports whether app-v13's consensus rule (the corrected
// narrow bookkeeping-key AppHash exclusion) is in force at this height.
// app-v13 is the highest independent gate today, so for now this is exactly
// postAppV13Fork; it exists as a named helper so the NEXT fork can OR itself
// in here without touching every callsite. NOTE for the next AppHash-rule
// fork: hash rules REPLACE each other — mirror the postAppV12Rules precedence
// pattern (check the newest rule first in FinalizeBlock) rather than ORing
// into this helper blindly.
func (app *SageApp) postAppV13Rules(height int64) bool {
	return app.postAppV13Fork(height)
}

// postAppV15Rules reports whether app-v15's consensus rules (the verb-ladder
// deprecation-authz gate on processMemoryChallenge + the level-3 grant-cap
// loosening) are in force at this height. These are ADDITIVE rules (like
// app-v10/v11), so each NEXT independent fork ORs itself in here at one site
// instead of touching every callsite: app-v15's rules are active whenever
// app-v15 OR any higher independent gate (app-v16, app-v17) is. Collapses to
// exactly postAppV15Fork on every chain where the higher gates are unset, so
// historical blocks replay byte-identically. Do NOT OR this into
// postAppV12Rules/postAppV13Rules — those are mutually-exclusive
// AppHash-REPLACEMENT rules, deliberately non-subsumed.
func (app *SageApp) postAppV15Rules(height int64) bool {
	return app.postAppV15Fork(height) || app.postAppV16Fork(height) || app.postAppV17Fork(height) || app.postAppV18Fork(height) || app.postAppV19Fork(height) || app.postAppV20Fork(height) || app.postAppV21Fork(height) || app.postAppV22Fork(height) || app.postAppV23Fork(height)
}

// refreshAppV9Fork populates appV9AppliedHeight from the persisted upgrade
// audit trail. Called on boot (so a node restarting on a post-fork chain picks
// up the gate without waiting for activation) and after the activation block in
// FinalizeBlock. Returns nil-record on every existing chain (no "app-v9" record
// has ever been written), so the gate stays dormant and replay is unaffected.
func (app *SageApp) refreshAppV9Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(appV9UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", appV9UpgradeName).Msg("read app-v9 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.appV9AppliedHeight = rec.AppliedHeight
}

// refreshAppV10Fork populates appV10AppliedHeight from the persisted upgrade
// audit trail. Called on boot and after the activation block in FinalizeBlock.
// Returns nil-record on every existing chain (no "app-v10" record has ever been
// written), so the gate stays dormant and replay is unaffected.
func (app *SageApp) refreshAppV10Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(appV10UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", appV10UpgradeName).Msg("read app-v10 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.appV10AppliedHeight = rec.AppliedHeight
}

// refreshAppV11Fork populates appV11AppliedHeight from the persisted upgrade
// audit trail. Called on boot and after the activation block in FinalizeBlock.
// Returns nil-record on every existing chain (no "app-v11" record has ever been
// written), so the gate stays dormant and replay is unaffected.
func (app *SageApp) refreshAppV11Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(appV11UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", appV11UpgradeName).Msg("read app-v11 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.appV11AppliedHeight = rec.AppliedHeight
}

// refreshAppV12Fork populates appV12AppliedHeight from the persisted upgrade
// audit trail. Called on boot and after the activation block in FinalizeBlock.
// Returns nil-record on every existing chain (no "app-v12" record has ever been
// written), so the gate stays dormant and replay is unaffected.
func (app *SageApp) refreshAppV12Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(appV12UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", appV12UpgradeName).Msg("read app-v12 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.appV12AppliedHeight = rec.AppliedHeight
}

// appliedUpgradeTargetAtHeight reports the TargetAppVersion of an upgrade
// whose audit record says it activated at exactly this height, if any. Used by
// FinalizeBlock to re-emit the version.app ConsensusParamUpdates when a
// crashed node replays an activation block whose plan MarkUpgradeApplied
// already deleted (the plan delete + audit write are durable in BadgerDB
// independent of ABCI Commit). Scans the canonical activation-record names
// (app-v2..app-v<max>) — the audit trail is keyed by name, and every
// gate-effective activation uses a canonical name (non-canonical legacy names
// never flipped a gate, so they have nothing to re-emit). Reads committed
// consensus state only — deterministic across replicas.
func (app *SageApp) appliedUpgradeTargetAtHeight(height int64) (uint64, bool) {
	for v := uint64(2); v <= maxSupportedAppVersion; v++ {
		rec, err := app.badgerStore.GetAppliedUpgrade(tx.CanonicalUpgradeName(v))
		if err != nil || rec == nil {
			continue
		}
		if rec.AppliedHeight == height {
			return rec.TargetAppVersion, true
		}
	}
	return 0, false
}

// refreshAppV13Fork populates appV13AppliedHeight from the persisted upgrade
// audit trail. Called on boot and after the activation block in FinalizeBlock.
// Returns nil-record on every chain that has not activated app-v13, so the
// gate stays dormant and replay is unaffected.
func (app *SageApp) refreshAppV13Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(appV13UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", appV13UpgradeName).Msg("read app-v13 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.appV13AppliedHeight = rec.AppliedHeight
}

// refreshAppV14Fork populates appV14AppliedHeight from the persisted upgrade
// audit trail. Called on boot and after the activation block in FinalizeBlock,
// so a node restarting on a post-app-v14 chain re-derives the content-gate
// DEACTIVATION height and stops enforcing past it without waiting for the
// activation. Returns nil-record on every chain that has not activated app-v14,
// so the deactivation stays dormant and replay is unaffected.
func (app *SageApp) refreshAppV14Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(appV14UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", appV14UpgradeName).Msg("read app-v14 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.appV14AppliedHeight = rec.AppliedHeight
}

// refreshAppV15Fork populates appV15AppliedHeight from the persisted upgrade
// audit trail. Called from both constructors on boot so a node restarting on a
// post-app-v15 chain re-derives the activation height. Returns nil-record on
// every chain that has not activated app-v15, so the gate stays dormant and
// replay is unaffected. (FinalizeBlock sets the field inline at the activation
// block; this refresh runs only on construction.)
func (app *SageApp) refreshAppV15Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(appV15UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", appV15UpgradeName).Msg("read app-v15 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.appV15AppliedHeight = rec.AppliedHeight
}

// refreshAppV16Fork populates appV16AppliedHeight from the persisted upgrade
// record on construction. Returns a nil-record on every chain that has not
// activated app-v16, so the gate stays dormant and replay is unaffected.
func (app *SageApp) refreshAppV16Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(appV16UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", appV16UpgradeName).Msg("read app-v16 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.appV16AppliedHeight = rec.AppliedHeight
}

// refreshAppV17Fork populates appV17AppliedHeight from the persisted upgrade
// record on construction. Returns a nil-record on every chain that has not
// activated app-v17, so the gate stays dormant and replay is unaffected.
func (app *SageApp) refreshAppV17Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(appV17UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", appV17UpgradeName).Msg("read app-v17 applied-upgrade record")
		return
	}
	if rec == nil {
		return
	}
	app.appV17AppliedHeight = rec.AppliedHeight
}

func (app *SageApp) refreshAppV18Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(appV18UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", appV18UpgradeName).Msg("read app-v18 applied-upgrade record")
		return
	}
	if rec != nil {
		app.appV18AppliedHeight = rec.AppliedHeight
	}
}

// refreshAppV19Fork populates appV19AppliedHeight from the persisted upgrade
// record on construction. Returns a nil-record on every chain that has not
// activated app-v19, so the gate stays dormant and replay is unaffected.
func (app *SageApp) refreshAppV19Fork() {
	rec, err := app.badgerStore.GetAppliedUpgrade(appV19UpgradeName)
	if err != nil {
		app.logger.Warn().Err(err).Str("name", appV19UpgradeName).Msg("read app-v19 applied-upgrade record")
		return
	}
	if rec != nil {
		app.appV19AppliedHeight = rec.AppliedHeight
	}
}

// refreshAppV21Fork restores the corroboration-weighted challenge gate from
// the canonical applied-upgrade audit. app-v21 must follow an already-valid
// app-v20 chain, so no additional ceremony marker is required.
func (app *SageApp) refreshAppV21Fork() error {
	app.appV21AppliedHeight = 0
	rec, err := app.badgerStore.GetAppliedUpgrade(appV21UpgradeName)
	if err != nil {
		return fmt.Errorf("read applied %s record: %w", appV21UpgradeName, err)
	}
	if rec == nil {
		return nil
	}
	if rec.Name != appV21UpgradeName {
		return fmt.Errorf("applied %s record has name %q", appV21UpgradeName, rec.Name)
	}
	if rec.TargetAppVersion != 21 {
		return fmt.Errorf(
			"applied %s record has target app version %d, want 21",
			appV21UpgradeName, rec.TargetAppVersion,
		)
	}
	if rec.AppliedHeight <= 0 {
		return fmt.Errorf(
			"applied %s record has non-positive height %d",
			appV21UpgradeName, rec.AppliedHeight,
		)
	}
	if app.state == nil {
		return fmt.Errorf("applied %s record cannot be checked without app state", appV21UpgradeName)
	}
	// MarkUpgradeApplied runs in FinalizeBlock before Commit advances the
	// persisted AppState, so exactly state.Height+1 is the only legitimate
	// ahead-of-state crash window.
	if app.state.Height < rec.AppliedHeight-1 {
		return fmt.Errorf(
			"applied %s height %d is ahead of persisted app height %d",
			appV21UpgradeName, rec.AppliedHeight, app.state.Height,
		)
	}
	app.appV21AppliedHeight = rec.AppliedHeight
	return nil
}

func (app *SageApp) validateAppV21Prerequisite() error {
	if app.appV21AppliedHeight > 0 && app.appV20AppliedHeight <= 0 {
		return fmt.Errorf("applied %s requires a valid applied %s predecessor", appV21UpgradeName, appV20UpgradeName)
	}
	if app.appV21AppliedHeight > 0 && app.appV21AppliedHeight <= app.appV20AppliedHeight {
		return fmt.Errorf(
			"applied %s height %d must be after applied %s height %d",
			appV21UpgradeName, app.appV21AppliedHeight,
			appV20UpgradeName, app.appV20AppliedHeight,
		)
	}
	return nil
}

// validateAppliedAppV20State restores the v11.9 gate and enforces the persisted
// activation invariant during construction. A missing record leaves the gate
// dormant for pre-v11.9 chains. A structurally valid applied target-20 record
// without the separate domain key is a legacy unsupported-future activation,
// not a v11.9 ceremony: v11.8 could create that record but had no domain field.
// It therefore remains dormant (and retains the historical version-handshake
// failure) instead of retroactively enabling app-v20. Once the domain key is
// present, it must be the immutable canonical 32-byte value and the proposal's
// resource-audit marker must still be retained, or startup fails. The two-key
// tag prevents a stray domain key from reclassifying a legacy applied record.
// The cached height is assigned only after every ceremony check succeeds.
func (app *SageApp) validateAppliedAppV20State() error {
	app.appV20AppliedHeight = 0
	rec, err := app.badgerStore.GetAppliedUpgrade(appV20UpgradeName)
	if err != nil {
		return fmt.Errorf("read applied %s record: %w", appV20UpgradeName, err)
	}
	if rec == nil {
		return nil
	}
	if rec.Name != appV20UpgradeName {
		return fmt.Errorf("applied %s record has name %q", appV20UpgradeName, rec.Name)
	}
	if rec.TargetAppVersion != 20 {
		return fmt.Errorf(
			"applied %s record has target app version %d, want 20",
			appV20UpgradeName,
			rec.TargetAppVersion,
		)
	}
	if rec.AppliedHeight <= 0 {
		return fmt.Errorf(
			"applied %s record has non-positive height %d",
			appV20UpgradeName,
			rec.AppliedHeight,
		)
	}
	if app.state == nil {
		return fmt.Errorf("applied %s record cannot be checked without app state", appV20UpgradeName)
	}
	// MarkUpgradeApplied runs during FinalizeBlock before Commit persists the
	// new AppState height, so exactly state.Height+1 is the legitimate crash
	// window. Anything farther ahead cannot have been produced by this state
	// machine and must not silently defer the fork gate.
	if app.state.Height < rec.AppliedHeight-1 {
		return fmt.Errorf(
			"applied %s height %d is ahead of persisted app height %d",
			appV20UpgradeName,
			rec.AppliedHeight,
			app.state.Height,
		)
	}
	domain, err := app.badgerStore.GetState(governanceDelegationDomainStateKey)
	if err != nil {
		return fmt.Errorf(
			"applied %s at height %d cannot read governance delegation domain: %w",
			appV20UpgradeName,
			rec.AppliedHeight,
			err,
		)
	}
	if len(domain) == 0 {
		// Old binaries could apply an unsupported target-20 plan, but they could
		// not write either v11.9 ceremony tag. Preserve only that exact legacy
		// state; a retained marker without its domain is a partial ceremony.
		auditComplete, auditErr := app.appV20LegacyResourceAuditComplete()
		if auditErr != nil {
			return fmt.Errorf(
				"applied %s at height %d has invalid retained ceremony marker: %w",
				appV20UpgradeName,
				rec.AppliedHeight,
				auditErr,
			)
		}
		if auditComplete {
			return fmt.Errorf(
				"applied %s at height %d retains its ceremony marker but has no governance delegation domain",
				appV20UpgradeName,
				rec.AppliedHeight,
			)
		}
		return nil
	}
	if len(domain) != sha256.Size {
		return fmt.Errorf(
			"applied %s at height %d has invalid governance delegation domain: governance delegation domain has length %d, want %d",
			appV20UpgradeName,
			rec.AppliedHeight,
			len(domain),
			sha256.Size,
		)
	}
	auditComplete, auditErr := app.appV20LegacyResourceAuditComplete()
	if auditErr != nil {
		return fmt.Errorf(
			"applied %s at height %d has invalid retained ceremony marker: %w",
			appV20UpgradeName,
			rec.AppliedHeight,
			auditErr,
		)
	}
	if !auditComplete {
		return fmt.Errorf(
			"applied %s at height %d is missing its retained legacy resource audit marker",
			appV20UpgradeName,
			rec.AppliedHeight,
		)
	}
	app.appV20AppliedHeight = rec.AppliedHeight
	return nil
}

// GovernanceDelegationDomain returns the lowercase hex chain domain that
// clients bind into every delegated post-app-v20 governance request. Empty
// means app-v20 has not materialized the domain (or the store is unreadable),
// in which case the REST/dashboard governance gateway must fail closed.
func (app *SageApp) GovernanceDelegationDomain() string {
	domain, err := app.governanceDelegationDomain()
	if err != nil {
		return ""
	}
	return hex.EncodeToString(domain)
}

func (app *SageApp) governanceDelegationDomain() ([]byte, error) {
	domain, err := app.badgerStore.GetState(governanceDelegationDomainStateKey)
	if err != nil {
		return nil, fmt.Errorf("load governance delegation domain: %w", err)
	}
	if len(domain) != sha256.Size {
		return nil, fmt.Errorf("governance delegation domain has length %d, want %d", len(domain), sha256.Size)
	}
	return domain, nil
}

// ensureGovernanceDelegationDomain performs the one-time activation write. It
// is idempotent so replay after a crash between FinalizeBlock and Commit reads
// the already materialized value instead of deriving a second one.
func (app *SageApp) ensureGovernanceDelegationDomain(encoded string) error {
	domain, err := hex.DecodeString(encoded)
	if err != nil || len(domain) != sha256.Size || hex.EncodeToString(domain) != encoded {
		return fmt.Errorf("approved governance delegation domain must be canonical 32-byte lowercase hex")
	}
	existing, err := app.badgerStore.GetState(governanceDelegationDomainStateKey)
	if err != nil {
		return fmt.Errorf("read existing governance delegation domain: %w", err)
	}
	if len(existing) != 0 {
		if len(existing) != sha256.Size {
			return fmt.Errorf("existing governance delegation domain has length %d, want %d", len(existing), sha256.Size)
		}
		if !bytes.Equal(existing, domain) {
			return fmt.Errorf("existing governance delegation domain differs from the quorum-approved app-v20 plan")
		}
		return nil
	}
	return app.badgerStore.SetState(governanceDelegationDomainStateKey, domain)
}

// recordAppV9Branch records which branch (pre/post app-v9) a gated handler took,
// as a Prometheus counter for the fork-activation dashboard. Metrics do NOT
// enter the AppHash (ComputeAppHash reads BadgerDB only), so this is purely
// observational and never affects replay.
func recordAppV9Branch(postFork bool) {
	branch := "pre"
	if postFork {
		branch = "post"
	}
	metrics.ForkBranchTotal.WithLabelValues("app-v9", branch).Inc()
}

// recordAppV10Branch is the app-v10 sibling of recordAppV9Branch. Metrics-only,
// never in the AppHash.
func recordAppV10Branch(postFork bool) {
	branch := "pre"
	if postFork {
		branch = "post"
	}
	metrics.ForkBranchTotal.WithLabelValues("app-v10", branch).Inc()
}

// recordAppV11Branch is the app-v11 sibling of recordAppV10Branch. Metrics-only,
// never in the AppHash.
func recordAppV11Branch(postFork bool) {
	branch := "pre"
	if postFork {
		branch = "post"
	}
	metrics.ForkBranchTotal.WithLabelValues("app-v11", branch).Inc()
}

// recordAppV15Branch is the app-v15 sibling of recordAppV11Branch. Metrics-only,
// never in the AppHash — counts the pre/post split of the verb-ladder gate.
func recordAppV15Branch(postFork bool) {
	branch := "pre"
	if postFork {
		branch = "post"
	}
	metrics.ForkBranchTotal.WithLabelValues("app-v15", branch).Inc()
}

// materializeAppV11Admin establishes a deterministic on-chain chain-admin at the
// app-v11 activation block so disabling the per-node SQL admin bootstrap (#36) can
// never leave the chain admin-less (#35). It is a NO-OP when an admin already
// exists — the normal case, since a post-app-v8 chain needed an admin to PROPOSE
// this very upgrade — and only fires for the degenerate state where none does
// (e.g. a skip-ahead that proposed app-v11 from a pre-app-v8 height, before the
// admin gate). The admin is the lexicographically-smallest committed validator: a
// pure function of the committed validator set (BadgerDB), identical on every
// replica, so the RegisterAgent write keeps the AppHash in lockstep — never per-node
// SQL. (A governance-supplied admin ID in the upgrade plan is a possible future
// refinement.) Called once, from the FinalizeBlock activation arm.
func (app *SageApp) materializeAppV11Admin(height int64) {
	// Already have an admin? Do nothing — don't mint an unwanted validator-admin.
	agents, err := app.badgerStore.ListRegisteredAgents()
	if err != nil {
		app.logger.Error().Err(err).Msg("app-v11 admin materialize: list agents failed")
		return
	}
	for i := range agents {
		if agents[i].Role == "admin" {
			return
		}
	}
	// No admin on chain — deterministically pick the smallest committed validator.
	vals, err := app.badgerStore.LoadValidators()
	if err != nil {
		app.logger.Error().Err(err).Msg("app-v11 admin materialize: load validators failed")
		return
	}
	smallest := ""
	for id := range vals {
		if smallest == "" || id < smallest {
			smallest = id
		}
	}
	if smallest == "" {
		app.logger.Error().Int64("height", height).Msg("app-v11 admin materialize: no validators to derive an admin from — chain left admin-less")
		return
	}
	// If the chosen validator is already a registered agent (e.g. a member with
	// metadata), elevate it to admin while PRESERVING its identity fields rather
	// than blind-overwriting them; register fresh otherwise. Reads committed state
	// only, so the choice and the written bytes are identical on every replica.
	name, bio, provider, p2p := "chain-admin", "", "", ""
	if existing, gErr := app.badgerStore.GetRegisteredAgent(smallest); gErr == nil && existing != nil {
		name, bio, provider, p2p = existing.Name, existing.BootBio, existing.Provider, existing.P2PAddress
	}
	if regErr := app.badgerStore.RegisterAgent(smallest, name, "admin", bio, provider, p2p, height); regErr != nil {
		app.logger.Error().Err(regErr).Str("admin_id", smallest[:16]).Msg("app-v11 admin materialize: RegisterAgent failed")
		return
	}
	app.logger.Warn().Str("admin_id", smallest[:16]).Int64("height", height).Msg("app-v11: no on-chain admin at activation — materialized the smallest validator as chain-admin")
}

// recordV8_5Branch is the v8.5 sibling of recordV8_4Branch. Same metric
// name (sage_fork_branch_total) with fork="v8.5" so dashboards can plot
// all five activations side by side.
func recordV8_5Branch(postFork bool) {
	branch := "pre"
	if postFork {
		branch = "post"
	}
	metrics.ForkBranchTotal.WithLabelValues("v8.5", branch).Inc()
}

// SetContentValidators installs the Layer-2 content-validator registry. nil (the
// default) leaves the gate inert — no registry, no enforcement. This is the ONLY
// runtime knob for the gate: there is no separate enable flag. Once a registry is
// wired AND the chain has activated the app-v7 fork, enforcement is automatic and
// chain-wide (driven by consensus state), not a per-node toggle. Boot-only: call
// once before the chain starts producing blocks; not safe to call concurrently
// with FinalizeBlock.
func (app *SageApp) SetContentValidators(r *contentvalidator.ContentValidatorRegistry) {
	app.contentValidators = r
}

// armContentValidatorsFromProvider installs the Layer-2 content-validation gate
// from a deployment-registered provider (contentvalidator.SetProvider) when one
// is present and an explicit registry was not already wired via
// SetContentValidators. SAGE registers no provider, so a stock build leaves the
// gate inert and every submission passes through. This is the release-stable
// arming seam that replaces per-release patches to the cmd entrypoints; see
// internal/contentvalidator/provider.go. Boot-only, called from the constructors.
func (app *SageApp) armContentValidatorsFromProvider() {
	if app.contentValidators != nil {
		return
	}
	// A context-aware provider takes precedence: it asked for live arm-time
	// chain state (the role resolver), so it is the richer registration. We hand
	// it a narrow armContext rather than the *SageApp directly, so a provider
	// cannot downcast back into mutable app internals — keeping this seam a real
	// decoupling boundary, not just an ergonomic alias.
	if reg := contentvalidator.BuildFromProviderWithContext(armContext{app: app}); reg != nil {
		app.contentValidators = reg
		if contentvalidator.HasProvider() {
			app.logger.Warn().Msg("both a context-aware and a no-arg content-validator provider are registered; using the context-aware one")
		}
		app.logger.Info().Msg("Layer-2 content-validation gate armed from registered context provider")
		return
	}
	if reg := contentvalidator.BuildFromProvider(); reg != nil {
		app.contentValidators = reg
		app.logger.Info().Msg("Layer-2 content-validation gate armed from registered provider")
	}
}

// armContext is the minimal, read-only view of app state handed to a
// context-aware content-validator provider (contentvalidator.ProviderWithContext)
// at arm time. It deliberately wraps *SageApp behind a narrow interface so a
// provider can capture arm-time chain state WITHOUT being able to reach back
// into mutable app internals (no downcast to *SageApp). The only state it
// exposes — the per-call read-only on-chain role lookup — is exactly what the
// gate already consumes inside FinalizeBlock, so it adds no new nondeterminism
// surface.
type armContext struct{ app *SageApp }

// RoleResolver satisfies contentvalidator.ArmContext by forwarding the app's
// existing deterministic, read-only role lookup.
func (c armContext) RoleResolver() func(agentID string) string { return c.app.RoleResolver() }

// ContentValidationEnforcementWarning returns a non-empty operator warning when
// this node will NOT enforce the Layer-2 content-validation gate while its
// bounded consensus window is live — app-v7 is active, app-v14 has not yet
// deactivated it, and no validator registry is compiled in. Such a node is internally consistent
// and MUST stay bootable (a generic-only fleet is a valid deployment), so this is
// an advisory, not a fatal guard: returning an error here would brick a healthy
// app-v7 chain on restart.
//
// The hazard it surfaces is a MIXED fleet — if some validators run a registry-
// wired binary and others do not, the wired nodes reject (Code 18) where the bare
// nodes write (Code 0), diverging the AppHash. A local boot check cannot see
// peers, so it cannot prove parity; it can only flag that THIS node won't enforce
// so operators ensure every validator runs the same registry-wired build before
// activating app-v7. Returns "" when there is nothing to warn about.
func (app *SageApp) ContentValidationEnforcementWarning() string {
	if app.appV7AppliedHeight > 0 && app.appV14AppliedHeight == 0 && app.contentValidators == nil {
		return fmt.Sprintf(
			"content-validation fork app-v7 is active at height %d but this node has no "+
				"content-validator registry compiled in: it will NOT enforce the Layer-2 gate. "+
				"If any peer validator DOES enforce, this node will diverge (it writes Code 0 "+
				"where an enforcing peer rejects Code 18). Ensure every validator runs the same "+
				"registry-wired build.",
			app.appV7AppliedHeight)
	}
	return ""
}

// RoleResolver returns a deterministic, read-only role lookup over on-chain
// agent state, intended to be captured ONCE at boot by a deployment's content
// validators so they can enforce signer-role authority from chain state rather
// than from a self-asserted role string in the record body.
//
// The returned closure performs a single read-only Badger lookup per call and
// returns "" when the agent is unknown or the read errors. GetRegisteredAgent
// returns (nil, err) on a missing key, so the `|| a == nil` guard is
// load-bearing: it prevents a nil-pointer deref on the *OnChainAgent returned
// alongside the not-found error.
//
// Consensus-safety: pure w.r.t. consensus — no time, no goroutines, no network,
// no writes; only a read-only Badger View. The string it returns is the RAW
// on-chain role as registered; any mapping from that to a deployment's own
// schema role vocabulary is the deployment's concern, not the chain's.
func (app *SageApp) RoleResolver() func(agentID string) string {
	return func(agentID string) string {
		a, err := app.badgerStore.GetRegisteredAgent(agentID)
		if err != nil || a == nil {
			return ""
		}
		return a.Role
	}
}

// reconcilePoEForkMonotonicity makes the v8.x PoE fork gates monotonic: a higher
// fork being active implies every lower one is too. If an upgrade jumps straight
// to a higher app version (e.g. app-v2 → app-v5, skipping app-v3/app-v4), the
// intermediate gates would otherwise stay 0, producing an incoherent state where
// postV8_4Fork is true but postV8_2Fork is false — domain-conditional weighting
// live without the PoE-weighted quorum it assumes, 56-byte vstats written while
// SetEpochWeights is suppressed (poe-drift audit). This backfills any unset lower
// gate to the height of the higher activation.
//
// It is IN-MEMORY only — derived identically on every replica from the same
// persisted activation records, so it never writes a key and never changes the
// AppHash keyspace by itself. On a sequentially-upgraded chain (every real chain)
// each lower gate already carries its own earlier height, so the `== 0` backfills
// never fire and the reconciliation is a no-op — replay stays byte-identical.
// Applied after the gate refreshes on boot AND after the activation block sets a
// gate, so the two paths converge on the same coherent state.
func (app *SageApp) reconcilePoEForkMonotonicity() {
	// Gates ordered low→high. Walk from the top down, carrying the height of the
	// nearest SET gate above; an unset gate inherits that height. This keeps the
	// activation heights non-decreasing (v8 ≤ v8_2 ≤ v8_3 ≤ v8_4 ≤ v8_5) so each
	// lower fork is active wherever a higher one is — backfilling a skipped gate to
	// the NEAREST higher activation, not the topmost (which would wrongly push a low
	// gate's activation later than an already-set intermediate gate's).
	// NOTE: appV7AppliedHeight (content-validator fork) is DELIBERATELY
	// excluded from this slice. It is an independent feature gate, not part of
	// the v8 PoE monotonic chain (v8 <= v8_2 <= ... <= v8_5); coupling its
	// activation height to the PoE forks would be wrong.
	gates := []*int64{&app.v8AppliedHeight, &app.v8_2AppliedHeight, &app.v8_3AppliedHeight, &app.v8_4AppliedHeight, &app.v8_5AppliedHeight}
	var nearestAbove int64
	for i := len(gates) - 1; i >= 0; i-- {
		if *gates[i] > 0 {
			nearestAbove = *gates[i]
		} else if nearestAbove > 0 {
			*gates[i] = nearestAbove
		}
	}
}

// refreshPoEWeights hydrates each validator's in-memory PoEWeight from the
// last poew:<id> set persisted by processEpoch. Called on boot after
// LoadValidators so a node restarting between epoch boundaries does NOT
// reset weights to zero — that would diverge consensus from any peer
// still running with the in-memory values. On a fresh chain (no
// poew:current marker yet) this is a no-op and the bootstrap fallback in
// checkAndApplyQuorum takes care of pre-first-epoch quorum decisions.
//
// Validators present in the persisted set but absent from the in-memory
// set are ignored (they were removed via governance after the epoch
// boundary). Validators present in the in-memory set but absent from the
// persisted set keep PoEWeight == 0 and hit the bootstrap fallback path.
func (app *SageApp) refreshPoEWeights() {
	weights, ok, err := app.badgerStore.GetEpochWeights()
	if err != nil {
		app.logger.Warn().Err(err).Msg("load epoch weights")
		return
	}
	if !ok {
		return // pre-first-epoch chain
	}
	for _, v := range app.validators.GetAll() {
		if w, present := weights[v.ID]; present {
			v.PoEWeight = w
		}
	}
	app.logger.Info().Int("hydrated", len(weights)).Msg("PoE weights restored from BadgerDB")
}

// poeWeightOrFallback returns the validator's persisted PoE weight if it's
// positive, otherwise an equal-share fallback of 1/N. Three call sites use
// the fallback path:
//
//   - Between activation block H_act and the first post-fork epoch boundary,
//     no poew:* keys exist yet — every validator hits the fallback so quorum
//     behaves identically to the pre-fork equal-weight branch.
//   - A validator added via governance at a non-boundary block carries
//     PoEWeight == 0 until the next processEpoch runs — they get 1/N until
//     then so they aren't silently disenfranchised for up to 100 blocks.
//   - Defensive guard against a poew:<id> entry being missing for an
//     otherwise-active validator (should not happen, but cheap to handle).
//
// Returning 1/N (rather than a fixed 1.0) keeps the fallback contribution
// in the same numeric range as NormalizeWeights' output, so a mid-epoch
// validator add doesn't suddenly contribute more weight than peers whose
// weights have been capped at RepCap. Quorum decisions are ratio-only
// (HasQuorum: acceptWeight/totalWeight >= 2/3) so the choice doesn't
// affect the threshold either way — the win is legibility of the
// acceptWeight/totalWeight audit log lines.
func poeWeightOrFallback(w float64, n int) float64 {
	if w > 0 {
		return w
	}
	if n <= 0 {
		return 1.0
	}
	return 1.0 / float64(n)
}

// poeFactorsPostV83 computes the post-v8.3 PoE input factors (accuracy,
// recency, corroboration) for a validator from its on-chain vstats record and
// the current block context. It is the single source of truth shared by
// processEpoch's per-epoch scalar weight and v8.4's per-memory domain-conditional
// quorum weight — any divergence between the two computations would split
// consensus, so both call here rather than inlining the arithmetic twice. A nil
// stats (validator never reached a terminal verdict) reads as the EWMA
// cold-start prior (0.5 accuracy), epsilon-floor recency, and zero corroboration.
//
// The same record shape backs both the global vstats:<v> stats and the per-domain
// vstats_domain:<v>:<D> stats, so this helper computes a domain-scoped accuracy
// just as readily as the global one — v8.4's quorum path calls it twice.
func poeFactorsPostV83(stats *store.ValidatorStats, height int64, blockTime time.Time) (accuracy, recency, corroboration float64) {
	var tracker poe.EWMATracker
	if stats != nil {
		tracker = poe.EWMATracker{
			WeightedSum: stats.EWMAWeightedSum,
			WeightDenom: stats.EWMAWeightDenom,
			Count:       int64(stats.EWMACount), // #nosec G115 -- non-negative
		}
	}
	accuracy = tracker.Accuracy()

	if stats != nil && stats.LastBlockHeight > 0 {
		blocksSinceLast := height - int64(stats.LastBlockHeight) // #nosec G115 -- block height fits in int64
		if blocksSinceLast < 0 {
			blocksSinceLast = 0
		}
		hoursSinceLast := float64(blocksSinceLast) * 3.0 / 3600.0
		recency = poe.RecencyScore(blockTime.Add(-time.Duration(hoursSinceLast*float64(time.Hour))), blockTime)
	} else {
		recency = poe.EpsilonFloor
	}

	corrCount := 0
	if stats != nil {
		corrCount = int(stats.CorrCount) // #nosec G115 -- bounded count
	}
	corroboration = poe.CorroborationScore(corrCount, poe.CorrMax)
	return
}

// poeFactorsPostV29 is the architecture-deterministic form of
// poeFactorsPostV83. It keeps the same committed inputs and time semantics, but
// uses explicitly rounded arithmetic for every value that can reach a persisted
// PoE weight.
func poeFactorsPostV29(stats *store.ValidatorStats, height int64, blockTime time.Time) (accuracy, recency, corroboration float64) {
	var tracker poe.EWMATracker
	if stats != nil {
		tracker = poe.EWMATracker{
			WeightedSum: stats.EWMAWeightedSum,
			WeightDenom: stats.EWMAWeightDenom,
			Count:       int64(stats.EWMACount), // #nosec G115 -- non-negative
		}
	}
	accuracy = tracker.AccuracyDeterministic()

	if stats != nil && stats.LastBlockHeight > 0 {
		blocksSinceLast := height - int64(stats.LastBlockHeight) // #nosec G115 -- block height fits in int64
		if blocksSinceLast < 0 {
			blocksSinceLast = 0
		}
		hoursSinceLast := float64(blocksSinceLast) * 3.0 / 3600.0
		recency = poe.RecencyScoreDeterministic(blockTime.Add(-time.Duration(hoursSinceLast*float64(time.Hour))), blockTime)
	} else {
		recency = poe.EpsilonFloor
	}

	corrCount := 0
	if stats != nil {
		corrCount = int(stats.CorrCount) // #nosec G115 -- bounded count
	}
	corroboration = poe.CorroborationScoreDeterministic(corrCount, poe.CorrMax)
	return
}

// defaultFlushMaxRetries caps Commit's SQLITE_BUSY retry loop. At 30 tries
// with backoff capped at 5s, sustained contention is tolerated for several
// minutes before the node panics — long enough to absorb realistic lock
// pile-ups, short enough that a broken store surfaces in operator-visible
// time rather than hanging the consensus pipeline forever.
const defaultFlushMaxRetries = 30

// NewSageApp creates a new SAGE ABCI application.
func NewSageApp(badgerPath string, postgresURL string, logger zerolog.Logger) (*SageApp, error) {
	bs, err := store.NewBadgerStore(badgerPath)
	if err != nil {
		return nil, fmt.Errorf("open badger: %w", err)
	}

	ctx := context.Background()
	ps, err := store.NewPostgresStore(ctx, postgresURL)
	if err != nil {
		_ = bs.CloseBadger()
		return nil, fmt.Errorf("connect postgres: %w", err)
	}

	state, err := LoadState(bs)
	if err != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, fmt.Errorf("load state: %w", err)
	}

	valSet := validator.NewValidatorSet()

	app := &SageApp{
		badgerStore:     bs,
		offchainStore:   ps,
		validators:      valSet,
		phiTracker:      poe.NewPhiTracker(50),
		govEngine:       governance.NewEngine(bs, &validatorSetAdapter{vs: valSet}),
		state:           state,
		logger:          logger.With().Str("component", "abci").Logger(),
		SuppCache:       NewSupplementaryCache(),
		flushMaxRetries: defaultFlushMaxRetries,
	}
	app.refreshV8Fork()
	app.refreshV8_2Fork()
	app.refreshV8_3Fork()
	app.refreshV8_4Fork()
	app.refreshV8_5Fork()
	app.refreshAppV7Fork()
	app.refreshAppV8Fork()
	app.refreshAppV9Fork()
	app.refreshAppV10Fork()
	app.refreshAppV11Fork()
	app.refreshAppV12Fork()
	app.refreshAppV13Fork()
	app.refreshAppV14Fork()
	app.refreshAppV15Fork()
	app.refreshAppV16Fork()
	app.refreshAppV17Fork()
	app.refreshAppV18Fork()
	app.refreshAppV19Fork()
	if invariantErr := app.validateAppliedAppV20State(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV21Fork(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV21Prerequisite(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV22Fork(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV22Prerequisite(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV23Fork(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV23Prerequisite(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV24Fork(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV24Prerequisite(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV25Fork(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV25Prerequisite(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV26Fork(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV26Prerequisite(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV27Fork(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV27Prerequisite(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV28Fork(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV28Prerequisite(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV29Fork(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV29Prerequisite(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV30Fork(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV30Prerequisite(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV30RecoveryState(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV31Fork(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV31Prerequisite(); invariantErr != nil {
		_ = ps.Close()
		_ = bs.CloseBadger()
		return nil, invariantErr
	}
	app.reconcilePoEForkMonotonicity()

	// Reload persisted validators from BadgerDB (survives restart)
	persistedVals, err := bs.LoadValidators()
	if err != nil {
		logger.Warn().Err(err).Msg("failed to load persisted validators")
	} else if len(persistedVals) > 0 {
		for id, power := range persistedVals {
			info := restoredValidatorInfo(id, power)
			if addErr := app.validators.AddValidator(info); addErr != nil {
				logger.Warn().Err(addErr).Str("validator", id).Msg("failed to restore validator")
			}
		}
		logger.Info().Int("validators", app.validators.Size()).Msg("validators restored from state")
	}
	app.refreshPoEWeights()

	taintEvidenceStore, evidenceErr := store.OpenLocalTaintEvidenceStore(ctx, badgerPath)
	if evidenceErr != nil {
		app.logger.Warn().Err(evidenceErr).Msg("node-local taint evidence retention is unavailable")
	} else {
		app.taintEvidenceStore = taintEvidenceStore
	}
	app.armContentValidatorsFromProvider()
	app.startMemoryTaintMirrorWorker()

	return app, nil
}

// NewSageAppWithStores creates a SAGE ABCI application with pre-created stores.
// This allows plugging in any OffchainStore implementation (PostgresStore, SQLiteStore, etc.).
func NewSageAppWithStores(bs *store.BadgerStore, offchain store.OffchainStore, logger zerolog.Logger) (*SageApp, error) {
	state, err := LoadState(bs)
	if err != nil {
		return nil, fmt.Errorf("load state: %w", err)
	}

	valSet := validator.NewValidatorSet()
	evidenceStore, _ := offchain.(store.TaintEvidenceStore)

	app := &SageApp{
		badgerStore:        bs,
		offchainStore:      offchain,
		taintEvidenceStore: evidenceStore,
		validators:         valSet,
		phiTracker:         poe.NewPhiTracker(50),
		govEngine:          governance.NewEngine(bs, &validatorSetAdapter{vs: valSet}),
		state:              state,
		logger:             logger.With().Str("component", "abci").Logger(),
		SuppCache:          NewSupplementaryCache(),
		flushMaxRetries:    defaultFlushMaxRetries,
	}
	app.refreshV8Fork()
	app.refreshV8_2Fork()
	app.refreshV8_3Fork()
	app.refreshV8_4Fork()
	app.refreshV8_5Fork()
	app.refreshAppV7Fork()
	app.refreshAppV8Fork()
	app.refreshAppV9Fork()
	app.refreshAppV10Fork()
	app.refreshAppV11Fork()
	app.refreshAppV12Fork()
	app.refreshAppV13Fork()
	app.refreshAppV14Fork()
	app.refreshAppV15Fork()
	app.refreshAppV16Fork()
	app.refreshAppV17Fork()
	app.refreshAppV18Fork()
	app.refreshAppV19Fork()
	if invariantErr := app.validateAppliedAppV20State(); invariantErr != nil {
		// The caller owns both injected stores. Returning an error must not
		// close process-shared projection or consensus handles behind it.
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV21Fork(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := bs.ValidateLegacyUpgradeLineageRepairAudit(); invariantErr != nil {
		return nil, fmt.Errorf("validate legacy upgrade lineage repair audit: %w", invariantErr)
	}
	if invariantErr := app.validateAppV21Prerequisite(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV22Fork(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV22Prerequisite(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV23Fork(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV23Prerequisite(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV24Fork(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV24Prerequisite(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV25Fork(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV25Prerequisite(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV26Fork(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV26Prerequisite(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV27Fork(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV27Prerequisite(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV28Fork(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV28Prerequisite(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV29Fork(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV29Prerequisite(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV30Fork(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV30Prerequisite(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV30RecoveryState(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.refreshAppV31Fork(); invariantErr != nil {
		return nil, invariantErr
	}
	if invariantErr := app.validateAppV31Prerequisite(); invariantErr != nil {
		return nil, invariantErr
	}
	app.reconcilePoEForkMonotonicity()

	persistedVals, err := bs.LoadValidators()
	if err != nil {
		logger.Warn().Err(err).Msg("failed to load persisted validators")
	} else if len(persistedVals) > 0 {
		for id, power := range persistedVals {
			info := restoredValidatorInfo(id, power)
			if addErr := app.validators.AddValidator(info); addErr != nil {
				logger.Warn().Err(addErr).Str("validator", id).Msg("failed to restore validator")
			}
		}
		logger.Info().Int("validators", app.validators.Size()).Msg("validators restored from state")
	}
	app.refreshPoEWeights()

	app.armContentValidatorsFromProvider()
	app.startMemoryTaintMirrorWorker()

	return app, nil
}

// restoredValidatorInfo hydrates the Ed25519 public key omitted by the legacy
// validator:<id> persistence format. The ID is itself the canonical hex public
// key on healthy chains, so this is an in-memory reconstruction and does not
// change AppHash or historical replay. Malformed/non-canonical legacy IDs remain
// loaded for pre-v20 compatibility; appV20ConsensusReadiness rejects them.
func restoredValidatorInfo(id string, power int64) *validator.ValidatorInfo {
	info := &validator.ValidatorInfo{ID: id, Power: power}
	if publicKey, err := auth.AgentIDToPublicKey(id); err == nil {
		info.PublicKey = append(ed25519.PublicKey(nil), publicKey...)
	}
	return info
}

// currentAppVersion reports the consensus app version this node announces to
// CometBFT in Info(): the highest activated fork's target version, or 1 if
// none has activated. FinalizeBlock bumps consensus_params.version.app to
// plan.TargetAppVersion when a fork activates, so a node restarting on a
// post-fork chain MUST report the same version here or the CometBFT handshake
// sees an app-version regression against the committed consensus params.
//
// The PoE fork gates (v8..v8_5) activate in order (reconcilePoEForkMonotonicity
// guarantees a higher PoE fork implies every lower one is applied too), so a
// top-down check returns the current version. The fields are populated by the
// refresh*Fork calls in both constructors before CometBFT ever calls Info(). A
// new fork must add its case here, mirroring the *UpgradeName constants
// (app-vN → version N).
//
// app-v7 (content-validation activation) is an INDEPENDENT feature gate,
// NOT a member of the v8 PoE monotonic ladder. Its version (7) is deliberately
// DECOUPLED from both the PoE chain and the watchdog target. But because 7 is
// the HIGHEST version any activation can commit, its case MUST rank FIRST: once
// FinalizeBlock bumps committed consensus_params.version.app to 7 on app-v7
// activation, Info() has to report 7 too — regardless of which PoE gates are
// also set — or the next handshake sees a 7→6 regression and halts the chain.
// app-v7 can activate even though the PoE gates below it have NOT (it is
// excluded from reconcilePoEForkMonotonicity), so it cannot lean on the
// top-down PoE ordering; it is checked as a standalone top case.
//
// LOCKSTEP INVARIANT (PoE ladder only): the highest PoE case here (app-v6 →
// v8_5AppliedHeight) MUST equal cmd/sage-gui's upgradeTargetAppVersion and the
// highest v8*UpgradeName fork. The app-v6 version-regression guard
// (processUpgradePropose) rejects TargetAppVersion <= currentAppVersion(), and
// the watchdog reads this value via /abci_info — if a future PoE fork bumps the
// watchdog target without extending this switch, the ceiling lags, the guard
// wrongly accepts the live version, and the watchdog re-proposes in a loop.
// Adding a PoE app-vN means: add a v8_(N-1)AppliedHeight gate, a case returning
// N here, bump the watchdog target, and extend
// TestUpgradeNameConstantsAreCanonical — all together.
//
// app-v7 is INTENTIONALLY EXEMPT from that lockstep: the watchdog target stays
// at 6 (cmd/sage-gui/upgrade_watchdog.go) so app-v7 NEVER auto-fires and only
// activates via an explicit governance plan {Name:"app-v7", TargetAppVersion:7}.
// Post-fix the top case here is 7 while the watchdog target is 6 BY DESIGN —
// and that is also loop-safe: an app-v7-active chain reports 7, watchdog target
// 6 <= 7, so the watchdog stops without re-proposing.
func (app *SageApp) currentAppVersion() uint64 {
	switch {
	case app.appV31AppliedHeight > 0 || app.freshGenesisAppVersion >= 31:
		return 31 // app-v31 (invocation-scoped content authority)
	case app.appV30AppliedHeight > 0 || app.freshGenesisAppVersion >= 30:
		return 30 // app-v30 (authenticated lineage and taint) — highest gate
	case app.appV29AppliedHeight > 0 || app.freshGenesisAppVersion >= 29:
		return 29 // app-v29 (architecture-independent PoE math) — highest gate
	case app.appV28AppliedHeight > 0 || app.freshGenesisAppVersion >= 28:
		return 28 // app-v28 (public-memory commitment + consensus co-commit rule) — highest gate
	case app.appV27AppliedHeight > 0 || app.freshGenesisAppVersion >= 27:
		return 27 // app-v27 (shared-author lifecycle + task proof normalization) — highest gate
	case app.appV26AppliedHeight > 0 || app.freshGenesisAppVersion >= 26:
		return 26 // app-v26 (consensus-backed Access Group authority) — highest gate
	case app.appV25AppliedHeight > 0 || app.freshGenesisAppVersion >= 25:
		return 25 // app-v25 (governed legacy-memory adoption) — highest gate
	case app.appV24AppliedHeight > 0 || app.freshGenesisAppVersion >= 24:
		return 24 // app-v24 (hash-preserving terminal memory lifecycle) — highest gate
	case app.appV23GenesisActive:
		return 23 // dual-signed first-party chains are born at app-v23
	case app.appV23AppliedHeight > 0:
		return 23 // app-v23 (root-attested local RBAC) — highest gate
	case app.appV22AppliedHeight > 0:
		return 22 // app-v22 (operator-controlled agent capabilities) — highest gate
	case app.appV21AppliedHeight > 0:
		return 21 // app-v21 (corroboration-weighted challenge rounds)
	case app.appV20AppliedHeight > 0:
		return 20 // app-v20 (v11.9 domain-scoped quorum foundation)
	case app.appV19AppliedHeight > 0:
		return 19 // app-v19 (empty scaffolding gate, v11.8 — off-consensus default-read flip only)
	case app.appV18AppliedHeight > 0:
		return 18 // app-v18 (explicit global-admin RBAC override) — independent gate, ranks below app-v19 (19 > 18)
	case app.appV17AppliedHeight > 0:
		return 17 // app-v17 (reinstate + quorum challenge + delegated-proof hardening, v11.5)
	case app.appV16AppliedHeight > 0:
		return 16 // app-v16 (domainless-forget remediation, v11.2) — independent gate, ranks above app-v15 (16 > 15)
	case app.appV15AppliedHeight > 0:
		return 15 // app-v15 (empty fork-gate scaffolding, v11) — independent gate, ranks above app-v14 (15 > 14)
	case app.appV14AppliedHeight > 0:
		return 14 // app-v14 (content-validator gate deactivation, v10.7.0) — independent gate, ranks above app-v13 (14 > 13)
	case app.appV13AppliedHeight > 0:
		return 13 // app-v13 (corrected narrow AppHash exclusion, v10.5.1) — independent gate, ranks above app-v12 (13 > 12)
	case app.appV12AppliedHeight > 0:
		return 12 // app-v12 (whole-prefix state: AppHash exclusion, issue #40 — superseded by app-v13) — independent gate, ranks above app-v11 (12 > 11)
	case app.appV11AppliedHeight > 0:
		return 11 // app-v11 (activation-block deterministic chain-admin + SQL-admin-bootstrap disable) — independent gate, ranks above app-v10 (11 > 10)
	case app.appV10AppliedHeight > 0:
		return 10 // app-v10 (corroboration integrity guard + on-chain author) — independent gate, ranks above app-v9 (10 > 9)
	case app.appV9AppliedHeight > 0:
		return 9 // app-v9 (consensus-path nonce + admin self-grant downgrade) — independent gate, ranks above app-v8 (9 > 8)
	case app.appV8AppliedHeight > 0:
		return 8 // app-v8 (quorum-gated upgrades) — independent gate, ranks above app-v7 (8 > 7)
	case app.appV7AppliedHeight > 0:
		return 7 // app-v7 (content-validation activation) — independent gate, ranks above the PoE ladder
	case app.v8_5AppliedHeight > 0:
		return 6 // app-v6 (v8.5 upgrade-machinery hardening)
	case app.v8_4AppliedHeight > 0:
		return 5 // app-v5 (v8.4 domain-factor)
	case app.v8_3AppliedHeight > 0:
		return 4 // app-v4 (v8.3 PoE signals)
	case app.v8_2AppliedHeight > 0:
		return 3 // app-v3 (v8.2 PoE-weighted quorum)
	case app.v8AppliedHeight > 0:
		return 2 // app-v2 (v8.0 access-control)
	default:
		return 1
	}
}

// maxSupportedAppVersion is the readiness ceiling for upgrade auto-voting
// (currently app-v29): a validator must never vote to activate an upgrade it
// cannot execute — doing so would commit consensus version.app=N while the
// binary still runs at N-1, halting the chain on the next CometBFT handshake
// (the maxSupportedAppVersion footgun). Bump this in lockstep with every new
// appV<N>UpgradeName fork gate, EXCEPT for a gate that deliberately ships
// dormant: a gate may be compiled ahead of its activation evidence, in which
// case the auto-voter must abstain on it and only the quorum-approved explicit
// path can activate it, until this ceiling is raised in the change that carries
// the evidence (app-v29 travelled exactly that path; see
// docs/reference/concepts/app-v29-poe-determinism.md).
const maxSupportedAppVersion uint64 = 29

// maxCompiledAppVersion is the highest app version this binary has a compiled
// fork gate for. app-v30 and app-v31 remain outside the auto-vote ceiling;
// explicit quorum-approved governance is required to activate them.
const maxCompiledAppVersion uint64 = 31

// MaxSupportedAppVersion returns the auto-vote readiness ceiling, which is the
// highest app version this binary is prepared to activate unattended. Operator
// tooling (cmd/sage-gui `upgrade propose`, `upgrade status`, `upgrade
// preflight`) reads it to refuse proposing a target the auto-voter would not
// vote for — the same ceiling ActiveUpgradeVote enforces. A compiled gate can
// sit above it deliberately while its activation evidence is gathered
// (maxCompiledAppVersion), and such a gate can only be activated by an
// explicitly proposed plan that reaches quorum, because the auto-voter
// abstains and no personal node advances itself. Exported because cmd/sage-gui lives outside this
// package; see maxSupportedAppVersion for the footgun this guards against.
func MaxSupportedAppVersion() uint64 { return maxSupportedAppVersion }

// MaxCompiledAppVersion returns the highest app version this binary has a
// compiled fork gate for. It is what compatibility checks must use: a chain
// whose committed version is at or below this value can be served by this
// binary, even when the gate is still dormant below the auto-vote ceiling. The
// two differ only while a gate is compiled ahead of its activation evidence.
func MaxCompiledAppVersion() uint64 { return maxCompiledAppVersion }

// SetExpectedGovernanceDelegationDomain derives the app-v20 domain from the
// runtime's authoritative CometBFT chain_id. It affects only whether this node
// auto-votes an upgrade; it never enters FinalizeBlock or AppHash computation.
func (app *SageApp) SetExpectedGovernanceDelegationDomain(chainID string) error {
	domain, err := governance.DelegationDomainForChainID(chainID)
	if err != nil {
		return err
	}
	if app.badgerStore != nil {
		if fresh, freshErr := app.badgerStore.GetFreshGenesisActivation(); freshErr != nil {
			return freshErr
		} else if fresh != nil && fresh.Scope != domain {
			return fmt.Errorf("fresh genesis scope does not match runtime chain %q", chainID)
		}
		if genesis, genesisErr := app.badgerStore.GetAppV23GenesisActivation(); genesisErr != nil {
			return fmt.Errorf("read app-v23 genesis lineage: %w", genesisErr)
		} else if genesis != nil && genesis.Scope != domain {
			return fmt.Errorf(
				"app-v23 genesis scope %q does not match runtime chain %q governance domain %q",
				genesis.Scope, chainID, domain,
			)
		}
	}
	app.expectedGovernanceDomainMu.Lock()
	defer app.expectedGovernanceDomainMu.Unlock()
	if app.expectedGovernanceDomain != "" && app.expectedGovernanceDomain != domain {
		return fmt.Errorf(
			"governance delegation domain already bound to %q; refusing rebind to %q",
			app.expectedGovernanceDomain,
			domain,
		)
	}
	if app.expectedConsensusChainID != "" && app.expectedConsensusChainID != chainID {
		return fmt.Errorf(
			"consensus chain ID already bound to %q; refusing rebind to %q",
			app.expectedConsensusChainID,
			chainID,
		)
	}
	app.expectedGovernanceDomain = domain
	app.expectedConsensusChainID = chainID
	return nil
}

func (app *SageApp) expectedGovernanceDelegationDomain() string {
	app.expectedGovernanceDomainMu.RLock()
	defer app.expectedGovernanceDomainMu.RUnlock()
	return app.expectedGovernanceDomain
}

func (app *SageApp) expectedConsensusChainIDValue() string {
	app.expectedGovernanceDomainMu.RLock()
	defer app.expectedGovernanceDomainMu.RUnlock()
	return app.expectedConsensusChainID
}

func (app *SageApp) appV20BoundedConsensusReadiness() error {
	validators := app.validators.GetAll()
	if len(validators) > maxAppV20Validators {
		return fmt.Errorf("validator set has %d members, app-v20 limit %d", len(validators), maxAppV20Validators)
	}
	for _, current := range validators {
		if len(current.ID) > maxAppV20IdentifierBytes {
			return fmt.Errorf("validator identifier has %d bytes, app-v20 limit %d", len(current.ID), maxAppV20IdentifierBytes)
		}
		if len(current.PublicKey) != ed25519.PublicKeySize {
			return fmt.Errorf("validator %q has public key length %d, want %d", current.ID, len(current.PublicKey), ed25519.PublicKeySize)
		}
		if canonicalID := auth.PublicKeyToAgentID(current.PublicKey); current.ID != canonicalID {
			return fmt.Errorf("validator id %q does not canonically bind to its Ed25519 public key (want %q)", current.ID, canonicalID)
		}
	}
	active, err := app.govEngine.GetActiveProposal()
	if err != nil {
		return fmt.Errorf("read active governance proposal: %w", err)
	}
	if active != nil {
		if err := appV20Identifiers(
			id("active proposal id", active.ProposalID),
			id("active proposal target", active.TargetID),
			id("active proposal proposer", active.ProposerID),
		); err != nil {
			return err
		}
		if err := appV20Metadata("active proposal reason", active.Reason); err != nil {
			return err
		}
		if len(active.Payload) > maxAppV20ContentBytes {
			return fmt.Errorf("active proposal payload has %d bytes, app-v20 limit %d", len(active.Payload), maxAppV20ContentBytes)
		}
	}
	plan, planErr := app.badgerStore.GetUpgradePlan()
	if planErr != nil && !errors.Is(planErr, store.ErrNoUpgradePlan) {
		return fmt.Errorf("read pending upgrade plan: %w", planErr)
	}
	if plan != nil {
		if err := appV20Identifiers(
			id("pending upgrade name", plan.Name),
			id("pending upgrade digest", plan.BinarySHA256),
			id("pending upgrade proposer", plan.ProposerID),
			id("pending governance domain", plan.GovernanceDomain),
		); err != nil {
			return err
		}
	}
	return nil
}

func (app *SageApp) appV20LegacyResourceAuditComplete() (bool, error) {
	value, err := app.badgerStore.GetState(appV20LegacyResourceAuditStateKey)
	if err != nil {
		return false, fmt.Errorf("read app-v20 legacy resource audit marker: %w", err)
	}
	if value == nil {
		return false, nil
	}
	if !bytes.Equal(value, appV20LegacyResourceAuditValue) {
		return false, fmt.Errorf("app-v20 legacy resource audit marker is malformed")
	}
	return true, nil
}

func (app *SageApp) appV20ConsensusReadiness() error {
	if err := app.appV20BoundedConsensusReadiness(); err != nil {
		return err
	}
	complete, err := app.appV20LegacyResourceAuditComplete()
	if err != nil {
		return err
	}
	if !complete {
		return fmt.Errorf("authenticated legacy resource audit has not completed")
	}
	return nil
}

// appV20AuthenticatedProposalReadiness performs the one exhaustive legacy
// keyspace audit. It is called only after UpgradePropose has passed signature,
// canonical-field, registered-admin, and pending-plan authorization checks.
// Once the proposal exists, every intervening target-20 ceremony block is on
// the atomic/resource-limited path, so auto-voter ticks, quorum execution, and
// activation need only the bounded current-record checks above and never repeat
// this full scan. The caller persists the completion marker only after
// govEngine.Propose succeeds; a rejected transaction must never certify an
// audit or leave strict mode enabled.
func (app *SageApp) appV20AuthenticatedProposalReadiness() error {
	if err := app.appV20BoundedConsensusReadiness(); err != nil {
		return err
	}
	complete, err := app.appV20LegacyResourceAuditComplete()
	if err != nil {
		return err
	}
	if complete {
		return nil
	}
	if err := app.badgerStore.ValidateAppV20ResourceBounds(
		maxAppV20IdentifierBytes,
		maxAppV20MetadataBytes,
		maxAppV20EncodedRecordBytes,
		maxAppV20Validators,
	); err != nil {
		return fmt.Errorf("legacy consensus state is not app-v20-ready: %w", err)
	}
	return nil
}

// ActiveUpgradeVote reports the currently active OpUpgrade governance proposal,
// if any, for the in-process app-validators' auto-vote. It returns the proposal
// ID, the target app version, and whether THIS binary supports that target
// (target <= maxSupportedAppVersion). ok is false when there is no active
// upgrade proposal. The auto-voter accepts only when supported==true, so an
// upgrade the local binary cannot run never draws this node's voting power
// toward the 2/3 quorum — the liveness-layer guard against the
// maxSupportedAppVersion halt footgun (no consensus-rule change, no divergence
// risk, unlike a propose-time reject keyed on a per-binary constant).
//
// Read-only (badger MVCC reads via the governance engine), so it is safe to
// call from the validator goroutine concurrently with FinalizeBlock — the same
// pattern the memory-vote auto-voter already uses.
func (app *SageApp) ActiveUpgradeVote() (proposalID string, targetVersion uint64, supported, ok bool) {
	app.runtimeViewMu.RLock()
	defer app.runtimeViewMu.RUnlock()

	prop, err := app.govEngine.GetActiveProposal()
	if err != nil || prop == nil {
		return "", 0, false, false
	}
	if prop.Operation != governance.OpUpgrade {
		return "", 0, false, false
	}
	var payload UpgradeProposalPayload
	if uErr := json.Unmarshal(prop.Payload, &payload); uErr != nil {
		app.logger.Warn().Err(uErr).Str("proposal_id", prop.ProposalID).Msg("active OpUpgrade proposal has unparseable payload; skipping auto-vote")
		return "", 0, false, false
	}
	supported = payload.TargetAppVersion <= maxSupportedAppVersion
	appV20Ceremony := isAppV20CeremonyUpgrade(payload.Name, payload.TargetAppVersion, payload.GovernanceDomain)
	if payload.TargetAppVersion == 20 && !appV20Ceremony {
		// v11.8 could create a legacy empty-domain target-20 ballot. It remains
		// replayable, but this v11.9 binary must never vote it into activation.
		supported = false
	}
	if appV20Ceremony && app.currentAppVersion() != 19 {
		app.logger.Warn().
			Str("proposal_id", prop.ProposalID).
			Uint64("current_app_version", app.currentAppVersion()).
			Msg("app-v20 upgrade requires app-v19 as its immediate predecessor; skipping auto-vote")
		supported = false
	}
	expectedGovernanceDomain := app.expectedGovernanceDelegationDomain()
	if appV20Ceremony &&
		(expectedGovernanceDomain == "" || payload.GovernanceDomain != expectedGovernanceDomain) {
		app.logger.Warn().
			Str("proposal_id", prop.ProposalID).
			Str("proposed_domain", payload.GovernanceDomain).
			Str("expected_domain", expectedGovernanceDomain).
			Msg("app-v20 upgrade governance domain does not match this CometBFT chain; skipping auto-vote")
		supported = false
	}
	if appV20Ceremony && supported {
		if readinessErr := app.appV20ConsensusReadiness(); readinessErr != nil {
			app.logger.Warn().Err(readinessErr).Str("proposal_id", prop.ProposalID).
				Msg("local consensus state is not app-v20-ready; skipping auto-vote")
			supported = false
		}
	}
	if payload.Name == appV22UpgradeName && payload.TargetAppVersion == 22 {
		if app.currentAppVersion() != 21 {
			app.logger.Warn().
				Str("proposal_id", prop.ProposalID).
				Uint64("current_app_version", app.currentAppVersion()).
				Msg("app-v22 upgrade requires app-v21 as its immediate predecessor; skipping auto-vote")
			supported = false
		} else if payload.LineageRepair != "" {
			// A repair manifest carries historical evidence which cannot be
			// established from current consensus state alone. In particular, a
			// retained Comet block hash proves only what this validator's local
			// archive reports. Never turn local validation into an automatic vote:
			// every validator operator must independently inspect the exact
			// chain-bound manifest and cast an explicit governance vote. This is
			// intentionally true even for a one-validator chain.
			supported = false
			if _, _, repairErr := app.validateLegacyLineageRepair(payload.LineageRepair); repairErr != nil {
				app.logger.Warn().Err(repairErr).Str("proposal_id", prop.ProposalID).
					Msg("app-v22 lineage repair is invalid; automatic voting is disabled")
			} else {
				app.logger.Warn().Str("proposal_id", prop.ProposalID).
					Msg("app-v22 lineage repair requires manual validator review and vote; automatic voting is disabled")
			}
		} else if _, ladderErr := app.validatePersistedAppV22PredecessorLadder(); ladderErr != nil {
			app.logger.Warn().Err(ladderErr).Str("proposal_id", prop.ProposalID).
				Msg("app-v22 predecessor ladder is invalid; skipping auto-vote")
			supported = false
		}
	}
	if payload.Name == appV23UpgradeName && payload.TargetAppVersion == 23 {
		if app.currentAppVersion() != 22 {
			app.logger.Warn().
				Str("proposal_id", prop.ProposalID).
				Uint64("current_app_version", app.currentAppVersion()).
				Msg("app-v23 upgrade requires app-v22 as its immediate predecessor; skipping auto-vote")
			supported = false
		} else if _, ladderErr := app.validatePersistedAppV23PredecessorLadder(); ladderErr != nil {
			app.logger.Warn().Err(ladderErr).Str("proposal_id", prop.ProposalID).
				Msg("app-v23 predecessor ladder is invalid; skipping auto-vote")
			supported = false
		}
	}
	if payload.Name == appV24UpgradeName && payload.TargetAppVersion == 24 {
		if app.currentAppVersion() != 23 {
			app.logger.Warn().
				Str("proposal_id", prop.ProposalID).
				Uint64("current_app_version", app.currentAppVersion()).
				Msg("app-v24 upgrade requires app-v23 as its immediate predecessor; skipping auto-vote")
			supported = false
		} else if _, predecessorErr := app.validateAppV24Predecessor(); predecessorErr != nil {
			app.logger.Warn().Err(predecessorErr).Str("proposal_id", prop.ProposalID).
				Msg("app-v24 predecessor is invalid; skipping auto-vote")
			supported = false
		}
	}
	if payload.Name == appV25UpgradeName && payload.TargetAppVersion == 25 {
		if app.currentAppVersion() != 24 {
			app.logger.Warn().
				Str("proposal_id", prop.ProposalID).
				Uint64("current_app_version", app.currentAppVersion()).
				Msg("app-v25 upgrade requires app-v24 as its immediate predecessor; skipping auto-vote")
			supported = false
		} else if _, predecessorErr := app.validateAppV25Predecessor(); predecessorErr != nil {
			app.logger.Warn().Err(predecessorErr).Str("proposal_id", prop.ProposalID).
				Msg("app-v25 predecessor is invalid; skipping auto-vote")
			supported = false
		}
	}
	if payload.Name == appV26UpgradeName && payload.TargetAppVersion == 26 {
		if app.currentAppVersion() != 25 {
			app.logger.Warn().
				Str("proposal_id", prop.ProposalID).
				Uint64("current_app_version", app.currentAppVersion()).
				Msg("app-v26 upgrade requires app-v25 as its immediate predecessor; skipping auto-vote")
			supported = false
		} else if _, predecessorErr := app.validateAppV26Predecessor(); predecessorErr != nil {
			app.logger.Warn().Err(predecessorErr).Str("proposal_id", prop.ProposalID).
				Msg("app-v26 predecessor is invalid; skipping auto-vote")
			supported = false
		}
	}
	if payload.Name == appV27UpgradeName && payload.TargetAppVersion == 27 {
		if app.currentAppVersion() != 26 {
			app.logger.Warn().
				Str("proposal_id", prop.ProposalID).
				Uint64("current_app_version", app.currentAppVersion()).
				Msg("app-v27 upgrade requires app-v26 as its immediate predecessor; skipping auto-vote")
			supported = false
		} else if _, predecessorErr := app.validateAppV27Predecessor(); predecessorErr != nil {
			app.logger.Warn().Err(predecessorErr).Str("proposal_id", prop.ProposalID).
				Msg("app-v27 predecessor is invalid; skipping auto-vote")
			supported = false
		}
	}
	if payload.Name == appV28UpgradeName && payload.TargetAppVersion == 28 {
		if app.currentAppVersion() != 27 {
			app.logger.Warn().
				Str("proposal_id", prop.ProposalID).
				Uint64("current_app_version", app.currentAppVersion()).
				Msg("app-v28 upgrade requires app-v27 as its immediate predecessor; skipping auto-vote")
			supported = false
		} else if _, predecessorErr := app.validateAppV28Predecessor(); predecessorErr != nil {
			app.logger.Warn().Err(predecessorErr).Str("proposal_id", prop.ProposalID).
				Msg("app-v28 predecessor is invalid; skipping auto-vote")
			supported = false
		}
	}
	if payload.Name == appV29UpgradeName && payload.TargetAppVersion == 29 {
		if app.currentAppVersion() != 28 {
			app.logger.Warn().
				Str("proposal_id", prop.ProposalID).
				Uint64("current_app_version", app.currentAppVersion()).
				Msg("app-v29 upgrade requires app-v28 as its immediate predecessor; skipping auto-vote")
			supported = false
		} else if _, predecessorErr := app.validateAppV29Predecessor(); predecessorErr != nil {
			app.logger.Warn().Err(predecessorErr).Str("proposal_id", prop.ProposalID).
				Msg("app-v29 predecessor is invalid; skipping auto-vote")
			supported = false
		}
	}
	if payload.Name == appV30UpgradeName && payload.TargetAppVersion == 30 {
		if app.currentAppVersion() != 29 {
			app.logger.Warn().
				Str("proposal_id", prop.ProposalID).
				Uint64("current_app_version", app.currentAppVersion()).
				Msg("app-v30 upgrade requires app-v29 as its immediate predecessor; skipping auto-vote")
			supported = false
		} else if _, predecessorErr := app.validateAppV30Predecessor(); predecessorErr != nil {
			app.logger.Warn().Err(predecessorErr).Str("proposal_id", prop.ProposalID).
				Msg("app-v30 predecessor is invalid; skipping auto-vote")
			supported = false
		}
	}
	if payload.Name == appV31UpgradeName && payload.TargetAppVersion == 31 {
		if app.currentAppVersion() != 30 {
			app.logger.Warn().
				Str("proposal_id", prop.ProposalID).
				Uint64("current_app_version", app.currentAppVersion()).
				Msg("app-v31 upgrade requires app-v30 as its immediate predecessor; skipping auto-vote")
			supported = false
		} else if _, predecessorErr := app.validateAppV31Predecessor(); predecessorErr != nil {
			app.logger.Warn().Err(predecessorErr).Str("proposal_id", prop.ProposalID).
				Msg("app-v31 predecessor is invalid; skipping auto-vote")
			supported = false
		}
	}
	return prop.ProposalID, payload.TargetAppVersion, supported, true
}

// UpgradeProposalHasVote reports whether voterID already has a recorded vote on
// the given proposal. The upgrade auto-voter (internal/voter) uses it to
// make broadcasting self-healing: it re-votes every tick until the vote is
// confirmed on-chain, instead of suppressing the vote for the proposal's
// lifetime after a single fire-and-forget broadcast that may have been dropped
// (mempool full, RPC blip). The governance engine rejects duplicate votes, so a
// confirmed vote is never double-counted; on a lookup error we report false so a
// (harmless, idempotently-rejected) re-vote is attempted rather than risking a
// silently lost vote. Read-only (badger MVCC), safe from the validator goroutine.
func (app *SageApp) UpgradeProposalHasVote(proposalID, voterID string) bool {
	app.runtimeViewMu.RLock()
	defer app.runtimeViewMu.RUnlock()

	votes, err := app.govEngine.GetProposalVotes(proposalID)
	if err != nil {
		return false
	}
	_, ok := votes[voterID]
	return ok
}

// MemoryVoteTargetState is the auto-voter's committed-state receipt. A local
// SQL row is only a serving projection; it is never sufficient evidence for a
// consensus vote. Requiring the canonical Badger envelope on every app version
// prevents legacy SQL-only/hashless rows from entering an endless reject loop:
// their rejection cannot update canonical status because there is no content
// hash to preserve. App-v25 adopts recoverable legacy rows through its governed
// migration worker, after which they become ordinary canonical vote targets.
func (app *SageApp) MemoryVoteTargetState(memoryID, voterID string) (eligible, recorded bool) {
	app.runtimeViewMu.RLock()
	defer app.runtimeViewMu.RUnlock()

	if vote, err := app.badgerStore.GetState(
		fmt.Sprintf("vote:%s:%s", memoryID, voterID),
	); err == nil && len(vote) > 0 {
		return false, true
	}
	contentHash, status, err := app.badgerStore.GetMemoryHash(memoryID)
	if err != nil || len(contentHash) != sha256.Size {
		return false, false
	}
	return status == string(memory.StatusProposed), false
}

// Info returns application info for CometBFT handshake.
func (app *SageApp) Info(_ context.Context, req *abcitypes.RequestInfo) (*abcitypes.ResponseInfo, error) {
	app.runtimeViewMu.RLock()
	defer app.runtimeViewMu.RUnlock()

	ver := app.Version
	if ver == "" {
		ver = "dev"
	}
	return &abcitypes.ResponseInfo{
		Data:             "sage",
		Version:          ver,
		AppVersion:       app.currentAppVersion(),
		LastBlockHeight:  app.state.Height,
		LastBlockAppHash: app.state.AppHash,
	}, nil
}

// AcquireSnapshotStateFence pins the committed application tuple and prevents
// a subsequent Commit from publishing a newer tuple until release is called.
// The updater holds this fence through candidate verification and executable
// mutation; CometBFT provenance is verified independently from the captured
// state/block stores before the candidate is published.
func (app *SageApp) AcquireSnapshotStateFence() (height int64, appHash []byte, release func()) {
	app.runtimeViewMu.RLock()
	var once sync.Once
	release = func() { once.Do(app.runtimeViewMu.RUnlock) }
	if app.state == nil {
		return 0, nil, release
	}
	return app.state.Height, append([]byte(nil), app.state.AppHash...), release
}

// InitChain initializes the chain with genesis validators.
func (app *SageApp) InitChain(_ context.Context, req *abcitypes.RequestInitChain) (*abcitypes.ResponseInitChain, error) {
	app.runtimeViewMu.Lock()
	defer app.runtimeViewMu.Unlock()

	// Signed direct-genesis manifests are fail-closed contracts, unlike the
	// best-effort legacy initial_admin seed. Validate it before touching either
	// the in-memory validator set or Badger so a rejected InitChain cannot leave
	// stale validators behind for a corrected retry.
	fresh, freshErr := prevalidateFreshGenesisRequest(req)
	if freshErr != nil {
		return nil, freshErr
	}
	if err := prevalidateAppV23GenesisRequest(req); err != nil {
		return nil, err
	}

	if fresh != nil {
		if err := app.bootstrapFreshGenesis(req, *fresh); err != nil {
			return nil, err
		}
	} else if appV23GenesisManifestFromRequest(req) != nil {
		// Direct-v23 persists the exact singleton validator atomically with its
		// marker and policy state. Mirror it in memory only after that durable
		// transaction succeeds, so a rejected dirty-store Init leaves no retry
		// contamination.
		if err := app.seedGenesisAdmin(req); err != nil {
			return nil, err
		}
		if err := app.bindAppV23GenesisValidator(req.Validators[0]); err != nil {
			return nil, err
		}
	} else {
		// Preserve historical governed/legacy InitChain behavior byte-for-byte.
		valMap := make(map[string]int64, len(req.Validators))
		for _, v := range req.Validators {
			publicKey := append(ed25519.PublicKey(nil), v.PubKey.GetEd25519()...)
			info := &validator.ValidatorInfo{
				ID:        hex.EncodeToString(publicKey),
				PublicKey: publicKey,
				Power:     v.Power,
			}
			if err := app.validators.AddValidator(info); err != nil {
				app.logger.Warn().Err(err).Str("validator", info.ID).Msg("failed to add genesis validator")
			} else {
				valMap[info.ID] = info.Power
			}
		}
		if err := app.badgerStore.SaveValidators(valMap); err != nil {
			app.logger.Error().Err(err).Msg("failed to persist validators")
		}
		if err := app.seedGenesisAdmin(req); err != nil {
			return nil, err
		}
	}

	metrics.ValidatorCount.Set(float64(app.validators.Size()))
	app.logger.Info().Int("validators", app.validators.Size()).Msg("chain initialized")

	response := &abcitypes.ResponseInitChain{}
	if app.appV23GenesisActive || app.freshGenesisAppVersion > 0 {
		// CometBFT calls Info before InitChain on a fresh database. InitChain's
		// consensus-parameter response is the protocol-defined point that
		// changes that initial state from the constructor's version to the
		// signed genesis version before block 1 can be proposed.
		response.ConsensusParams = &cmtproto.ConsensusParams{
			Version: &cmtproto.VersionParams{App: app.currentAppVersion()},
		}
		appHash, hashErr := computeAppHashForRule(app.badgerStore, selectAppHashRule(1, app.appHashRuleInputsFromApp()))
		if hashErr != nil {
			return nil, fmt.Errorf("compute signed genesis AppHash: %w", hashErr)
		}
		// ResponseInitChain.AppHash is CometBFT's height-0 consensus state.
		// Do not mirror it into the application's state:app_hash bookkeeping
		// tuple. Existing recovery and state-sync invariants require the
		// application tuple to remain height=0/hash=empty until block 1 commits.
		// A crash before that commit safely re-runs InitChain and deterministically
		// recomputes the selected AppHash from the atomic genesis marker/state.
		if syncErr := app.badgerStore.DB().Sync(); syncErr != nil {
			return nil, fmt.Errorf("sync signed genesis state: %w", syncErr)
		}
		response.AppHash = appHash
	}
	return response, nil
}

func prevalidateAppV23GenesisRequest(req *abcitypes.RequestInitChain) error {
	if req == nil || len(req.AppStateBytes) == 0 {
		return nil
	}
	var appState struct {
		Sage struct {
			InitialAdmin    string                 `json:"initial_admin"`
			AppV23Bootstrap *AppV23GenesisManifest `json:"app_v23_bootstrap,omitempty"`
		} `json:"sage"`
	}
	if err := json.Unmarshal(req.AppStateBytes, &appState); err != nil {
		return nil // preserve malformed legacy app_state behavior
	}
	manifest := appState.Sage.AppV23Bootstrap
	if manifest == nil {
		return nil
	}
	if len(req.Validators) != 1 {
		return errors.New("app-v23 genesis bootstrap requires exactly one validator")
	}
	if len(req.Validators[0].PubKey.GetEd25519()) != ed25519.PublicKeySize {
		return errors.New("app-v23 genesis bootstrap validator must be a 32-byte Ed25519 public key")
	}
	if req.Validators[0].Power <= 0 {
		return errors.New("app-v23 genesis bootstrap validator power must be positive")
	}
	validatorID := hex.EncodeToString(req.Validators[0].PubKey.GetEd25519())
	if manifest.ValidatorID != validatorID ||
		manifest.ValidatorPower != req.Validators[0].Power {
		return errors.New("app-v23 genesis bootstrap validator does not match signed manifest")
	}
	if _, err := VerifyAppV23GenesisManifest(req.ChainId, *manifest); err != nil {
		return fmt.Errorf("app-v23 genesis bootstrap rejected: %w", err)
	}
	if strings.TrimSpace(appState.Sage.InitialAdmin) != manifest.RootID {
		return errors.New("app-v23 genesis bootstrap root_id must equal sage.initial_admin")
	}
	return nil
}

func appV23GenesisManifestFromRequest(req *abcitypes.RequestInitChain) *AppV23GenesisManifest {
	if req == nil || len(req.AppStateBytes) == 0 {
		return nil
	}
	var appState struct {
		Sage struct {
			AppV23Bootstrap *AppV23GenesisManifest `json:"app_v23_bootstrap,omitempty"`
		} `json:"sage"`
	}
	if json.Unmarshal(req.AppStateBytes, &appState) != nil {
		return nil
	}
	return appState.Sage.AppV23Bootstrap
}

func (app *SageApp) bindAppV23GenesisValidator(update abcitypes.ValidatorUpdate) error {
	publicKey := append(ed25519.PublicKey(nil), update.PubKey.GetEd25519()...)
	id := hex.EncodeToString(publicKey)
	current := app.validators.GetAll()
	if len(current) == 1 && current[0].ID == id && current[0].Power == update.Power {
		return nil
	}
	for _, existing := range current {
		if err := app.validators.RemoveValidator(existing.ID); err != nil {
			return fmt.Errorf("clear stale app-v23 genesis validator %s: %w", existing.ID, err)
		}
	}
	if err := app.validators.AddValidator(&validator.ValidatorInfo{
		ID: id, PublicKey: publicKey, Power: update.Power,
	}); err != nil {
		return fmt.Errorf("bind app-v23 genesis validator: %w", err)
	}
	return nil
}

// seedGenesisAdmin registers the genesis app_state's `sage.initial_admin` as the
// chain-admin at height 1, so a personal single-node chain can climb the fork
// ladder to app-v13 without ever stranding at the propose admin-gate (issue #52).
//
// It is deliberately decoupled from the fork-version gates: the chain still births
// at app-v1 and climbs; this only seeds an admin AGENT record. currentAppVersion()
// reads only the fork-applied heights, never agent records, so there is no version
// handshake skew (the trap that retired the earlier app_version-coupled seed).
//
// Consensus-safety invariants (all enforced here, all covered by tests):
//   - empty app_state  -> no write -> byte-identical to the pre-#52 InitChain (the
//     replay/state-sync safety proof: every existing chain has no app_state).
//   - quorum (len(Validators) != 1) -> no write: a multi-validator genesis could
//     carry a per-node initial_admin and fork the height-1 AppHash.
//   - any unmarshal / hex-decode error or wrong length -> no write, no panic.
//   - already registered -> no write: InitChain re-runs on reset/state-sync, and we
//     must never clobber an evolved record back to genesis defaults.
//
// The parse uses a fixed typed struct (never map[string]interface{}, which would
// admit float64 / iteration-order non-determinism).
func (app *SageApp) seedGenesisAdmin(req *abcitypes.RequestInitChain) error {
	if len(req.AppStateBytes) == 0 {
		return nil // no app_state: identical to every chain born before this change
	}
	var as struct {
		Sage struct {
			InitialAdmin    string                 `json:"initial_admin"`
			AppV23Bootstrap *AppV23GenesisManifest `json:"app_v23_bootstrap,omitempty"`
		} `json:"sage"`
	}
	if err := json.Unmarshal(req.AppStateBytes, &as); err != nil {
		return nil // malformed legacy app_state -> no seed
	}
	if len(req.Validators) != 1 {
		if as.Sage.AppV23Bootstrap != nil {
			return errors.New("app-v23 genesis bootstrap requires exactly one validator")
		}
		return nil // legacy initial_admin remains personal-chain-only and optional
	}
	if manifest := as.Sage.AppV23Bootstrap; manifest != nil {
		digest, err := VerifyAppV23GenesisManifest(req.ChainId, *manifest)
		if err != nil {
			return fmt.Errorf("app-v23 genesis bootstrap rejected: %w", err)
		}
		if strings.TrimSpace(as.Sage.InitialAdmin) != manifest.RootID {
			return errors.New("app-v23 genesis bootstrap root_id must equal sage.initial_admin")
		}
		governanceDomain, err := governance.DelegationDomainForChainID(req.ChainId)
		if err != nil {
			return fmt.Errorf("derive app-v23 genesis governance domain: %w", err)
		}
		if err := app.badgerStore.BootstrapAppV23Genesis(store.AppV23GenesisBootstrap{
			RootID: manifest.RootID, Scope: governanceDomain, AgentID: manifest.AgentID,
			Profile: manifest.Profile, HomeDomain: manifest.HomeDomain,
			Clearance: manifest.Clearance, Capabilities: store.AgentCapabilities(manifest.Capabilities),
			Height: 1, BootstrapDigest: digest, ActivateAtGenesis: true,
			ValidatorID: manifest.ValidatorID, ValidatorPower: manifest.ValidatorPower,
		}); err != nil {
			return fmt.Errorf("app-v23 genesis bootstrap failed: %w", err)
		}
		app.appV23GenesisActive = true
		app.logger.Info().
			Str("root_id", shortConsensusID(manifest.RootID)).
			Str("agent_id", shortConsensusID(manifest.AgentID)).
			Msg("seeded root-bound app-v23 genesis bootstrap")
		return nil
	}
	raw, err := hex.DecodeString(strings.TrimSpace(as.Sage.InitialAdmin))
	if err != nil || len(raw) != ed25519.PublicKeySize {
		return nil // missing / non-hex / wrong length -> no seed
	}
	// Canonical lowercase hex: the signer derives lowercase (PublicKeyToAgentID) and
	// the propose gate compares agent_id verbatim, so an uppercase seed would strand.
	adminID := hex.EncodeToString(raw)
	if app.badgerStore.IsAgentRegistered(adminID) {
		return nil // idempotent across reset / state-sync re-InitChain
	}
	if err := app.badgerStore.RegisterAgent(adminID, "genesis-admin", "admin", "", "", "", 1); err != nil {
		app.logger.Error().Err(err).Str("admin_id", adminID[:16]).Msg("issue#52 genesis admin seed: RegisterAgent failed")
		return nil
	}
	app.logger.Info().Str("admin_id", adminID[:16]).Msg("issue#52: seeded genesis chain-admin from app_state.sage.initial_admin")
	return nil
}

// ValidatorIDs returns a snapshot of the current consensus validator-set IDs
// (hex-encoded Ed25519 public keys). Read-only and safe to call from the voter
// goroutine concurrently with FinalizeBlock — same contract as ActiveUpgradeVote.
func (app *SageApp) ValidatorIDs() []string {
	app.runtimeViewMu.RLock()
	defer app.runtimeViewMu.RUnlock()

	all := app.validators.GetAll()
	ids := make([]string, 0, len(all))
	for _, v := range all {
		ids = append(ids, v.ID)
	}
	return ids
}

// ReconcileSelfValidator is a ONE-TIME, SINGLE-NODE-ONLY local repair for chains
// that previously ran the retired RegisterAppValidators path (the 4-archetype
// simulation). Those chains persisted 4 seed-derived "app validator" keys into the
// validator:* keyspace — in two shapes, depending on the chain's birth version:
//
//   - {4 archetypes, selfID absent}: the node's votes are rejected under the
//     per-node voter (signer not in the set, processMemoryVote Code 13) and
//     memories stop committing.
//   - {selfID + 4 archetypes} (issue #37): genesis persisted the node's consensus
//     key to validator:*, and the old path's SaveValidators upsert added the
//     archetypes without ever deleting it. The node votes fine, but the 4 phantom
//     archetypes hold 4/5 of the power and never vote, so every governance quorum
//     (acceptPower*3 >= totalPower*2 over ALL validators) is unreachable.
//
// It collapses both shapes to {selfID} via a LOCAL full-replace of the
// validator:* keyspace — the same keyspace the old path wrote, which is folded
// into ComputeAppHash. Such a local, non-consensus validator write is SAFE ONLY on
// a single-node chain (no peers to diverge from); on a multi-validator chain it
// would fork the AppHash. The guard therefore refuses unless ALL of the following
// hold:
//
//  1. the set MINUS selfID equals EXACTLY the supplied archetypeIDs and nothing
//     else (same size, same ids) — the unambiguous fingerprint of
//     "RegisterAppValidators ran on this node." A healthy set ({selfID} alone, or
//     any genesis-seeded quorum) has no archetype members, and a real N-validator
//     quorum has non-archetype members — neither matches, so the repair cannot
//     fire there and re-running after a repair is a permanent no-op.
//  2. singleNode is true — the caller (cmd/sage-gui) asserts this node is not in
//     quorum mode.
//
// archetypeIDs is supplied by the caller, which owns the seed→key derivation, so
// this consensus package stays ignorant of that scheme. Returns (changed, error);
// (false, nil) is the guard declining — the normal, healthy path.
// ValidatorCount returns the number of consensus validators currently in the
// set. A count of 1 means a single-validator chain, where agent add/remove never
// changes the validator set (so a full genesis-regenerating redeploy is
// unnecessary). Read-only; safe to call from the dashboard layer.
func (app *SageApp) ValidatorCount() int {
	app.runtimeViewMu.RLock()
	defer app.runtimeViewMu.RUnlock()

	return app.validators.Size()
}

func (app *SageApp) ReconcileSelfValidator(selfID string, archetypeIDs []string, singleNode bool) (bool, error) {
	if !singleNode || selfID == "" || len(archetypeIDs) == 0 {
		return false, nil
	}
	current := app.validators.GetAll()

	// Partition the set into the node's own key and everything else; keep the
	// node's existing power when present (10 otherwise, the genesis default).
	selfPower := int64(10)
	selfPresent := false
	others := make([]string, 0, len(current))
	for _, v := range current {
		if v.ID == selfID {
			selfPresent = true
			selfPower = v.Power
			continue
		}
		others = append(others, v.ID)
	}

	// (1) the non-self members must equal EXACTLY the archetype fingerprint
	// (same size, same ids).
	if len(others) != len(archetypeIDs) {
		return false, nil
	}
	fingerprint := make(map[string]struct{}, len(archetypeIDs))
	for _, id := range archetypeIDs {
		fingerprint[id] = struct{}{}
	}
	for _, id := range others {
		if _, ok := fingerprint[id]; !ok {
			return false, nil // a non-archetype validator is present → not a legacy single-node chain
		}
	}

	// All guards passed: this is a legacy single-node chain. Persist a clean
	// validator:* set FIRST (full-replace drops the stale archetype keys so they
	// cannot resurrect as phantom non-voting validators on restart). Only mutate the
	// in-memory set AFTER the durable write succeeds, so a persist failure leaves
	// in-memory and disk consistently un-repaired — safely retried on next restart
	// rather than leaving the node voting with a key that isn't on disk.
	if err := app.badgerStore.ReplaceValidators(map[string]int64{selfID: selfPower}); err != nil {
		return false, fmt.Errorf("reconcile persist: %w", err)
	}
	for _, id := range archetypeIDs {
		_ = app.validators.RemoveValidator(id)
	}
	if !selfPresent {
		if err := app.validators.AddValidator(restoredValidatorInfo(selfID, selfPower)); err != nil {
			return false, fmt.Errorf("reconcile self validator: %w", err)
		}
	}
	metrics.ValidatorCount.Set(float64(app.validators.Size()))
	app.logger.Warn().
		Str("self", selfID[:16]).
		Int("removed_archetypes", len(archetypeIDs)).
		Msg("legacy app-validators replaced by node consensus key (single-node repair)")
	return true, nil
}

// RepairSelfDupRejectedMemories is a SINGLE-NODE-ONLY local repair for memories
// wrongly deprecated by the voter dedup self-match bug (v10.1.0 collapsed the
// archetype checks into one all-must-pass verdict, and dedupCheck's
// FindByContentHash matched the proposed memory's own row — so the node's single
// validator rejected every memory as a "duplicate" of itself, and the
// all-voted-no-quorum branch deprecated it on arrival).
//
// The off-chain store owns the candidate fingerprint (deprecated + exactly one
// vote: selfID reject "duplicate content%" + never challenged — see
// RepairSelfDupRejected); this side flips the matching chain state per candidate:
// memstatus back to proposed (content hash preserved) and the bogus vote:* key
// dropped, so the fixed voter re-votes each memory through a real block and
// quorum recommits it within a few ticks.
//
// Like ReconcileSelfValidator, this is a local, non-consensus write to state
// folded into ComputeAppHash — safe ONLY with no peers to diverge from. The guard
// therefore refuses unless singleNode is asserted by the caller AND the live
// validator set is exactly {selfID} (run it AFTER ReconcileSelfValidator so a
// just-collapsed legacy set qualifies). The chain flip is idempotent
// (already-proposed candidates are left as-is), so a crash between the chain and
// mirror writes is healed by the next startup's pass.
func (app *SageApp) RepairSelfDupRejectedMemories(ctx context.Context, selfID string, singleNode bool) (int, error) {
	if !singleNode || selfID == "" || app.offchainStore == nil {
		return 0, nil
	}
	if vals := app.validators.GetAll(); len(vals) != 1 || vals[0].ID != selfID {
		return 0, nil
	}
	return app.offchainStore.RepairSelfDupRejected(ctx, selfID, func(memoryID string) error {
		hash, status, err := app.badgerStore.GetMemoryHash(memoryID)
		if err != nil {
			return err
		}
		// Idempotent re-entry: a prior pass already flipped the chain side.
		if status != string(memory.StatusDeprecated) && status != string(memory.StatusProposed) {
			return fmt.Errorf("memory %s has chain status %q — not repairing", memoryID, status)
		}
		if status == string(memory.StatusDeprecated) {
			if err := app.badgerStore.SetMemoryHash(memoryID, hash, string(memory.StatusProposed)); err != nil {
				return err
			}
		}
		return app.badgerStore.DeleteState(fmt.Sprintf("vote:%s:%s", memoryID, selfID))
	})
}

// CheckTx validates a transaction before it enters the mempool.
func (app *SageApp) CheckTx(_ context.Context, req *abcitypes.RequestCheckTx) (*abcitypes.ResponseCheckTx, error) {
	app.runtimeViewMu.RLock()
	defer app.runtimeViewMu.RUnlock()

	// v11.9 advisory hygiene is intentionally active before the app-v20 fork.
	// Every validator must restart onto this binary before the tagged ceremony,
	// so rejecting a transaction that can never fit app-v20's global atomic
	// budget keeps a stale, individually-oversized mempool head from surviving
	// the transition. This is NOT a consensus rule: pre-v20 ProcessProposal and
	// FinalizeBlock retain their historical behavior for directly delivered and
	// replayed blocks.
	if len(req.Tx) > maxAppV20AtomicFinalizeTxBytes {
		return &abcitypes.ResponseCheckTx{
			Code: appV20ResourceLimitCode,
			Log: fmt.Sprintf(
				"app-v20 resource limit: raw transaction has %d bytes, limit %d",
				len(req.Tx),
				maxAppV20AtomicFinalizeTxBytes,
			),
		}, nil
	}
	parsedTx, err := tx.DecodeTx(req.Tx)
	if err != nil {
		return &abcitypes.ResponseCheckTx{Code: 1, Log: fmt.Sprintf("decode error: %v", err)}, nil
	}
	postAppV20 := app.isAppV20ActiveForNextTx()
	if postAppV20 {
		if tagErr := tx.ActivateMemorySubmitExtensions(
			parsedTx,
			true,
			app.postAppV30Fork(app.state.Height+1),
		); tagErr != nil {
			return &abcitypes.ResponseCheckTx{Code: 1, Log: fmt.Sprintf("decode app-v20 extension: %v", tagErr)}, nil
		}
	}
	// Static field bounds are likewise safe advisory admission hygiene before
	// activation. FinalizeBlock repeats them only under committed ceremony state,
	// which is the load-bearing replay boundary.
	if resourceErr := validateAppV20TxResources(parsedTx); resourceErr != nil {
		return &abcitypes.ResponseCheckTx{Code: appV20ResourceLimitCode, Log: "app-v20 resource limit: " + resourceErr.Error()}, nil
	}

	// Verify Ed25519 signature
	valid, err := tx.VerifyTx(parsedTx)
	if err != nil || !valid {
		metrics.TxRejectedTotal.WithLabelValues("invalid_signature").Inc()
		return &abcitypes.ResponseCheckTx{Code: 2, Log: "invalid signature"}, nil
	}

	// Check nonce (replay protection)
	agentID := auth.PublicKeyToAgentID(parsedTx.PublicKey)
	currentNonce, err := app.badgerStore.GetNonce(agentID)
	if err != nil {
		return &abcitypes.ResponseCheckTx{Code: 3, Log: fmt.Sprintf("nonce lookup error: %v", err)}, nil
	}
	// Preserve nonce-gate precedence, then recognize the narrow permanent
	// vote refusal before any downstream advisory stale-vote admission filter.
	if parsedTx.Nonce > currentNonce {
		if refusal := app.checkTxCommittedMemoryVote(parsedTx); refusal != nil {
			return refusal, nil
		}
	}
	// app-v9: reject the nonce-0 sentinel at mempool admission too, mirroring the
	// consensus-path gate (processTx). Gated on the app-v9 fork via state.Height so
	// pre-fork behaviour is unchanged.
	if parsedTx.Nonce == 0 && app.postAppV9Rules(app.state.Height+1) {
		metrics.TxRejectedTotal.WithLabelValues("replay_nonce").Inc()
		return &abcitypes.ResponseCheckTx{Code: 4, Log: "nonce 0 not permitted"}, nil
	}
	if parsedTx.Nonce <= currentNonce && currentNonce > 0 {
		metrics.TxRejectedTotal.WithLabelValues("replay_nonce").Inc()
		return &abcitypes.ResponseCheckTx{Code: 4, Log: fmt.Sprintf("nonce too low: got %d, expected > %d", parsedTx.Nonce, currentNonce)}, nil
	}

	// v8.0: reject post-fork tx types pre-fork so they never even hit the
	// mempool. Symmetric with the execution-side Code 10 returned by
	// processDomainReassign — keeps the wire surface honest and avoids
	// burning mempool slots on txs that can't execute yet.
	if parsedTx.Type == tx.TxTypeDomainReassign && !app.postV8Fork(app.state.Height+1) {
		return &abcitypes.ResponseCheckTx{Code: 10, Log: "unknown tx type"}, nil
	}

	// v11 (app-v15): reject co-commit txs pre-fork so they never reach the mempool.
	// LOAD-BEARING for mixed-binary safety: an old binary DECODE-fails these type
	// bytes (Code 1) while a v11 binary returns Code 10 — a v11 proposer seating a
	// type-31/32 tx pre-activation would diverge LastResultsHash across the set.
	// CheckTx has no block height, so gate on cached state height (single-chain, so
	// no cross-chain key collision). Symmetric with the exec-side Code 10.
	if (parsedTx.Type == tx.TxTypeCoCommitSubmit || parsedTx.Type == tx.TxTypeCoCommitAttest ||
		parsedTx.Type == tx.TxTypeCrossFedSet || parsedTx.Type == tx.TxTypeCrossFedRevoke) &&
		!app.postAppV15Fork(app.state.Height+1) {
		return &abcitypes.ResponseCheckTx{Code: 10, Log: "unknown tx type"}, nil
	}

	// v11.5 (app-v17): reject the new memory-reinstate tx pre-fork so it never
	// reaches the mempool. Symmetric with the exec-side Code 10 in
	// processMemoryReinstate. Same mixed-binary reasoning as the co-commit block:
	// an old binary DECODE-fails type byte 35 (Code 1) while a v17 binary returns
	// Code 10, so a v17 proposer seating one pre-activation would diverge
	// LastResultsHash. CheckTx has no block height, so gate on cached state
	// height (postAppV17Fork, not Rules). (TxTypeMemoryChallenge is a legacy type
	// with no CheckTx gate — C3's count-scaled behavior is layered inside its
	// handler behind postAppV17Rules, so nothing to add here for it.)
	if parsedTx.Type == tx.TxTypeMemoryReinstate && !app.isAppV17ActiveForNextTx() {
		return &abcitypes.ResponseCheckTx{Code: 10, Log: "unknown tx type"}, nil
	}
	if (parsedTx.Type == tx.TxTypeLocalAgentApprove ||
		parsedTx.Type == tx.TxTypeAgentRoleChange ||
		parsedTx.Type == tx.TxTypeAccessGroupMutate ||
		parsedTx.Type == tx.TxTypeRootCredentialRotate) &&
		!app.isAppV23ActiveForNextTx() {
		return &abcitypes.ResponseCheckTx{Code: 10, Log: "unknown tx type"}, nil
	}
	if parsedTx.Type == tx.TxTypeMemoryTaintWork &&
		!app.postAppV30Fork(app.state.Height+1) {
		return &abcitypes.ResponseCheckTx{Code: 10, Log: "unknown tx type"}, nil
	}
	// app-v26 extends the existing AccessGroupMutate wire payload rather than
	// allocating a new tx type. Before activation, a v26 binary can decode the
	// appended member_authority bytes but a still-rolling v25 binary rejects
	// them as trailing data. Never admit that mixed interpretation into a
	// pre-v26 block: it would produce different ExecTxResult codes and diverge
	// LastResultsHash. At and before activation height only the historical empty
	// field is admissible; once H+1 is active, mirror the consensus handler's
	// required-tier/delete validation as mempool hygiene.
	if parsedTx.Type == tx.TxTypeAccessGroupMutate && parsedTx.AccessGroupMutate != nil {
		mutation := parsedTx.AccessGroupMutate
		if !app.IsAppV26ActiveForNextTx() {
			if mutation.MemberAuthority != "" {
				return &abcitypes.ResponseCheckTx{Code: 10, Log: "unknown app-v26 access group authority"}, nil
			}
		} else if mutation.Delete {
			if mutation.MemberAuthority != "" {
				return &abcitypes.ResponseCheckTx{Code: 110, Log: "access denied"}, nil
			}
		} else if err := store.ValidateAppV26GroupAuthority(mutation.MemberAuthority); err != nil {
			return &abcitypes.ResponseCheckTx{Code: 110, Log: "access denied"}, nil
		}
	}
	// app-v26 also appends the expected-owner CAS binding to the existing
	// DomainReassign wire payload. A v25 validator re-encodes the historical
	// body without that trailing field while verifying the outer signature, so
	// admitting the extended form before H+1 would create a mixed-version
	// interpretation. Keep it out of the mempool through activation height H;
	// the consensus handler independently requires it once app-v26 is active.
	if parsedTx.Type == tx.TxTypeDomainReassign && parsedTx.DomainReassign != nil &&
		!app.IsAppV26ActiveForNextTx() && parsedTx.DomainReassign.ExpectedOwnerID != "" {
		return &abcitypes.ResponseCheckTx{Code: 10, Log: "unknown app-v26 domain owner binding"}, nil
	}
	if parsedTx.LocalElevation != nil && !app.isAppV23ActiveForNextTx() {
		return &abcitypes.ResponseCheckTx{Code: 10, Log: "unknown app-v23 elevation envelope"}, nil
	}

	// v11 (app-v15): keep post-fork AccessQuery txs out of the mempool. INVERTED
	// vs the block above — TxTypeAccessQuery is a KNOWN type today, so it is
	// rejected once the fork IS active (whereas the co-commit types are rejected
	// until active). The exec-side Code 10 is the load-bearing determinism
	// guarantee; this is mempool hygiene so a post-fork proposer never seats one.
	// Safe under mixed binaries: this fires only post-activation, by which point
	// every validator runs the v15 binary (activation requires the rolled binary).
	if parsedTx.Type == tx.TxTypeAccessQuery && app.postAppV15Fork(app.state.Height+1) {
		return &abcitypes.ResponseCheckTx{Code: 10, Log: "unknown tx type"}, nil
	}

	// app-v17: advisory mempool validation for delegated agent proofs. Wall
	// time is acceptable in CheckTx (which is not consensus); FinalizeBlock
	// repeats the check against req.Time and atomically consumes the proof.
	if app.isAppV17ActiveForNextTx() {
		if proofErr := app.enforceDelegatedAgentProofForFork(
			parsedTx, time.Now(), false,
			postAppV20, app.isAppV22ActiveForNextTx(),
			app.isAppV23ActiveForNextTx(), app.isAppV27ActiveForNextTx(),
			app.postAppV30Fork(app.state.Height+1),
		); proofErr != nil {
			metrics.TxRejectedTotal.WithLabelValues("agent_proof_binding").Inc()
			return &abcitypes.ResponseCheckTx{Code: 109, Log: fmt.Sprintf("agent proof rejected: %v", proofErr)}, nil
		}
	}

	return &abcitypes.ResponseCheckTx{Code: 0}, nil
}

func cloneValidatorSetForFinalize(source *validator.ValidatorSet) *validator.ValidatorSet {
	clone := validator.NewValidatorSet()
	if source == nil {
		return clone
	}
	for _, current := range source.GetAll() {
		info := &validator.ValidatorInfo{
			ID:        current.ID,
			PublicKey: append(ed25519.PublicKey(nil), current.PublicKey...),
			Power:     current.Power,
			PoEWeight: current.PoEWeight,
		}
		if err := clone.AddValidator(info); err != nil {
			panic(fmt.Sprintf("sage: clone validator %s for app-v20 FinalizeBlock: %v", current.ID, err))
		}
	}
	return clone
}

// cloneForAppV20Finalize constructs an independent mutable consensus graph.
// Process-owned handles (logger, projection, schedulers, content validator
// registry) are shared but never mutated by FinalizeBlock. Every mutable
// consensus object is copied and published only after the Badger transaction
// commits durably.
func (app *SageApp) cloneForAppV20Finalize(scopedStore *store.BadgerStore) *SageApp {
	app.runtimeViewMu.RLock()
	defer app.runtimeViewMu.RUnlock()

	clonedValidators := cloneValidatorSetForFinalize(app.validators)
	var clonedState *AppState
	if app.state != nil {
		clonedState = &AppState{
			Height: app.state.Height, AppHash: append([]byte(nil), app.state.AppHash...),
			EpochNum: app.state.EpochNum,
		}
	}
	clone := &SageApp{
		badgerStore: scopedStore, offchainStore: app.offchainStore,
		validators: clonedValidators, phiTracker: app.phiTracker.Clone(),
		govEngine: governance.NewEngine(scopedStore, &validatorSetAdapter{vs: clonedValidators}),
		state:     clonedState, logger: app.logger, Version: app.Version,
		flushMaxRetries: app.flushMaxRetries, SuppCache: app.SuppCache.cloneForFinalize(),
		snapshotScheduler: app.snapshotScheduler,
		v8AppliedHeight:   app.v8AppliedHeight, v8_2AppliedHeight: app.v8_2AppliedHeight,
		v8_3AppliedHeight: app.v8_3AppliedHeight, v8_4AppliedHeight: app.v8_4AppliedHeight,
		v8_5AppliedHeight: app.v8_5AppliedHeight,
		contentValidators: app.contentValidators, appV7AppliedHeight: app.appV7AppliedHeight,
		appV8AppliedHeight: app.appV8AppliedHeight, appV9AppliedHeight: app.appV9AppliedHeight,
		appV10AppliedHeight: app.appV10AppliedHeight, appV11AppliedHeight: app.appV11AppliedHeight,
		appV12AppliedHeight: app.appV12AppliedHeight, appV13AppliedHeight: app.appV13AppliedHeight,
		appV14AppliedHeight: app.appV14AppliedHeight, appV15AppliedHeight: app.appV15AppliedHeight,
		appV16AppliedHeight: app.appV16AppliedHeight, appV17AppliedHeight: app.appV17AppliedHeight,
		appV18AppliedHeight: app.appV18AppliedHeight, appV19AppliedHeight: app.appV19AppliedHeight,
		appV20AppliedHeight:      app.appV20AppliedHeight,
		appV21AppliedHeight:      app.appV21AppliedHeight,
		appV22AppliedHeight:      app.appV22AppliedHeight,
		appV23AppliedHeight:      app.appV23AppliedHeight,
		appV24AppliedHeight:      app.appV24AppliedHeight,
		appV25AppliedHeight:      app.appV25AppliedHeight,
		appV26AppliedHeight:      app.appV26AppliedHeight,
		appV27AppliedHeight:      app.appV27AppliedHeight,
		appV28AppliedHeight:      app.appV28AppliedHeight,
		appV29AppliedHeight:      app.appV29AppliedHeight,
		appV30AppliedHeight:      app.appV30AppliedHeight,
		appV31AppliedHeight:      app.appV31AppliedHeight,
		appV23GenesisActive:      app.appV23GenesisActive,
		freshGenesisAppVersion:   app.freshGenesisAppVersion,
		retainBlocks:             app.retainBlocks,
		expectedGovernanceDomain: app.expectedGovernanceDelegationDomain(),
		expectedConsensusChainID: app.expectedConsensusChainIDValue(),
	}
	clone.taintEvidenceReleaseMu.Lock()
	if len(app.taintEvidenceRelease) > 0 {
		clone.taintEvidenceRelease = make(map[string]struct{}, len(app.taintEvidenceRelease))
		for decisionID := range app.taintEvidenceRelease {
			clone.taintEvidenceRelease[decisionID] = struct{}{}
		}
	}
	clone.taintEvidenceReleaseMu.Unlock()
	if notifier := app.syncNotifier.Load(); notifier != nil {
		clone.syncNotifier.Store(notifier)
	}
	clone.govEngine.SetMemoryTaintGenesisActive(clone.freshGenesisAppVersion >= 30)
	return clone
}

// publishAppV20FinalizeLocked makes the fully committed speculative graph live.
// The caller must hold runtimeViewMu for writing. Commit deliberately acquires
// that lock before the speculative Badger transaction becomes visible, then
// keeps it through this in-memory swap, so off-consensus readers can never
// combine the new durable graph with the previous height/fork view.
func (app *SageApp) publishAppV20FinalizeLocked(clone *SageApp) {
	clone.taintEvidenceReleaseMu.Lock()
	if len(clone.taintEvidenceRelease) > 0 {
		app.taintEvidenceReleaseMu.Lock()
		if app.taintEvidenceRelease == nil {
			app.taintEvidenceRelease = make(map[string]struct{}, len(clone.taintEvidenceRelease))
		}
		for decisionID := range clone.taintEvidenceRelease {
			app.taintEvidenceRelease[decisionID] = struct{}{}
		}
		app.taintEvidenceReleaseMu.Unlock()
	}
	clone.taintEvidenceReleaseMu.Unlock()
	app.validators = clone.validators
	app.phiTracker = clone.phiTracker
	app.govEngine = governance.NewEngine(app.badgerStore, &validatorSetAdapter{vs: app.validators})
	app.state = clone.state
	app.pendingWrites = clone.pendingWrites
	app.v8AppliedHeight = clone.v8AppliedHeight
	app.v8_2AppliedHeight = clone.v8_2AppliedHeight
	app.v8_3AppliedHeight = clone.v8_3AppliedHeight
	app.v8_4AppliedHeight = clone.v8_4AppliedHeight
	app.v8_5AppliedHeight = clone.v8_5AppliedHeight
	app.appV7AppliedHeight = clone.appV7AppliedHeight
	app.appV8AppliedHeight = clone.appV8AppliedHeight
	app.appV9AppliedHeight = clone.appV9AppliedHeight
	app.appV10AppliedHeight = clone.appV10AppliedHeight
	app.appV11AppliedHeight = clone.appV11AppliedHeight
	app.appV12AppliedHeight = clone.appV12AppliedHeight
	app.appV13AppliedHeight = clone.appV13AppliedHeight
	app.appV14AppliedHeight = clone.appV14AppliedHeight
	app.appV15AppliedHeight = clone.appV15AppliedHeight
	app.appV16AppliedHeight = clone.appV16AppliedHeight
	app.appV17AppliedHeight = clone.appV17AppliedHeight
	app.appV18AppliedHeight = clone.appV18AppliedHeight
	app.appV19AppliedHeight = clone.appV19AppliedHeight
	app.appV20AppliedHeight = clone.appV20AppliedHeight
	app.appV21AppliedHeight = clone.appV21AppliedHeight
	app.appV22AppliedHeight = clone.appV22AppliedHeight
	app.appV23AppliedHeight = clone.appV23AppliedHeight
	app.appV24AppliedHeight = clone.appV24AppliedHeight
	app.appV25AppliedHeight = clone.appV25AppliedHeight
	app.appV26AppliedHeight = clone.appV26AppliedHeight
	app.appV27AppliedHeight = clone.appV27AppliedHeight
	app.appV28AppliedHeight = clone.appV28AppliedHeight
	app.appV29AppliedHeight = clone.appV29AppliedHeight
	app.appV30AppliedHeight = clone.appV30AppliedHeight
	app.appV31AppliedHeight = clone.appV31AppliedHeight
	app.appV23GenesisActive = clone.appV23GenesisActive
	app.freshGenesisAppVersion = clone.freshGenesisAppVersion
	app.govEngine.SetMemoryTaintGenesisActive(app.freshGenesisAppVersion >= 30)
}

// publishAppV20Finalize is retained for tests and other already-committed
// publication sites. The Commit path uses publishAppV20FinalizeLocked while
// holding the same lock across the preceding Badger commit.
func (app *SageApp) publishAppV20Finalize(clone *SageApp) {
	app.runtimeViewMu.Lock()
	defer app.runtimeViewMu.Unlock()
	app.publishAppV20FinalizeLocked(clone)
}

// requiresAppV20StrictRulesAt turns on v20 admission/resource/error semantics
// only from committed ceremony state. A raw target-20 transaction is excluded:
// during a rolling binary upgrade, a forged bootstrap transaction must execute
// every unrelated legacy transaction exactly as the old binary would.
func (app *SageApp) requiresAppV20StrictRulesAt(height int64) bool {
	if app.postAppV20Fork(height) ||
		(app.appV20AppliedHeight > 0 && height == app.appV20AppliedHeight && app.state != nil && app.state.Height < height) {
		return true
	}
	active, err := app.govEngine.GetActiveProposal()
	if err != nil {
		// Store uncertainty must never downgrade the durability boundary. The
		// atomic path will surface the same read failure while preserving the old
		// durable state; the legacy path could otherwise partially publish a block.
		return true
	}
	if isAppV20CeremonyProposal(active) {
		return true
	}
	plan, err := app.badgerStore.GetUpgradePlan()
	if err == nil && isAppV20CeremonyPlan(plan) {
		return true
	}
	if err != nil && !errors.Is(err, store.ErrNoUpgradePlan) {
		return true
	}
	auditComplete, auditErr := app.appV20LegacyResourceAuditComplete()
	if auditErr != nil || auditComplete {
		return true
	}
	return false
}

// requiresAppV20AtomicFinalizeAt is a durability selector, not a fork-rule
// selector. A raw target-20 bootstrap/cancel may safely choose the speculative
// transaction boundary, while requiresAppV20StrictRulesAt remains false until
// the authenticated proposal and audit marker are committed.
func (app *SageApp) requiresAppV20AtomicFinalizeAt(height int64, txs [][]byte) bool {
	if app.requiresAppV20StrictRulesAt(height) {
		return true
	}
	for _, rawTx := range txs {
		parsed, err := tx.DecodeTx(rawTx)
		if err != nil {
			continue
		}
		if parsed.Type == tx.TxTypeUpgradePropose && parsed.UpgradePropose != nil &&
			isAppV20CeremonyUpgrade(parsed.UpgradePropose.Name, parsed.UpgradePropose.TargetAppVersion, parsed.UpgradePropose.GovernanceDomain) {
			return true
		}
	}
	return false
}

func (app *SageApp) appV20PendingPlanFreezesValidatorReconfiguration() bool {
	plan, err := app.badgerStore.GetUpgradePlan()
	return err == nil && isAppV20CeremonyPlan(plan) && app.appV20AppliedHeight == 0
}

func (app *SageApp) requiresAppV20AtomicFinalize(req *abcitypes.RequestFinalizeBlock) bool {
	return req != nil && app.requiresAppV20AtomicFinalizeAt(req.Height, req.Txs)
}

func (app *SageApp) prepareAppV23MigrationStage(height int64) error {
	plan, err := app.badgerStore.GetUpgradePlan()
	if errors.Is(err, store.ErrNoUpgradePlan) {
		return nil
	}
	if err != nil {
		// Preserve the established post-v20 corruption path and error contract:
		// requiresAppV20StrictRulesAt selects the atomic transaction on read
		// uncertainty, then finalizeBlockUncommitted reports the authoritative
		// "atomic upgrade-plan read failed" error without publishing state.
		return nil
	}
	if plan == nil || plan.ActivationHeight != height ||
		plan.Name != appV23UpgradeName || plan.TargetAppVersion != 23 {
		return nil
	}
	scope, err := app.governanceDelegationDomain()
	if err != nil {
		return fmt.Errorf("resolve app-v23 scope before migration preparation: %w", err)
	}
	if err := app.badgerStore.PrepareAppV23Migration(hex.EncodeToString(scope), height); err != nil {
		return fmt.Errorf("prepare app-v23 large-roster migration: %w", err)
	}
	return nil
}

// FinalizeBlock processes all transactions in a block. Every post-app-v20
// block executes against one speculative Badger transaction that remains
// uncommitted until ABCI Commit. This makes the complete state transition —
// including proof claims, nonces, governance, ordinary state, AppHash, and the
// Commit handshake tuple — one crash-atomic durability unit.
// Pre-app-v20 blocks retain their historical incremental path byte-for-byte.
func (app *SageApp) FinalizeBlock(ctx context.Context, req *abcitypes.RequestFinalizeBlock) (*abcitypes.ResponseFinalizeBlock, error) {
	if app.pendingAppV20Finalize != nil {
		panic("sage: FinalizeBlock called before Commit completed the prior app-v20 block")
	}
	if !app.requiresAppV20AtomicFinalize(req) {
		var response *abcitypes.ResponseFinalizeBlock
		err := app.badgerStore.WithOrderedPublicationBarrier(
			func() func() {
				app.runtimeViewMu.Lock()
				return app.runtimeViewMu.Unlock
			},
			func(scopedStore *store.BadgerStore) error {
				// Legacy FinalizeBlock writes directly to the live database.
				// Route those nested writes through a barrier-scoped handle so
				// they do not recursively acquire the authorization/domain gates
				// already held outside runtimeViewMu.
				baseStore := app.badgerStore
				baseGovEngine := app.govEngine
				app.badgerStore = scopedStore
				app.govEngine = governance.NewEngine(
					scopedStore,
					&validatorSetAdapter{vs: app.validators},
				)
				defer func() {
					app.badgerStore = baseStore
					app.govEngine = baseGovEngine
				}()
				var finalizeErr error
				response, finalizeErr = app.finalizeBlockUncommitted(ctx, req)
				return finalizeErr
			},
		)
		return response, err
	}
	if app.postAppV20Fork(req.Height) && len(app.validators.GetAll()) > maxAppV20Validators {
		return nil, fmt.Errorf("sage: app-v20 validator set has %d members, limit %d", len(app.validators.GetAll()), maxAppV20Validators)
	}
	// A large app-v23 projection is prepared in durable, AppHash-invisible
	// batches before the speculative transaction takes its snapshot. Height H
	// is a quiescence barrier (enforced below), so the prepared roster is
	// exactly H-1 state and no accepted H transaction can invalidate it.
	if err := app.prepareAppV23MigrationStage(req.Height); err != nil {
		return nil, err
	}
	// Same shape for app-v28: the staged public-memory index is built before
	// the speculative transaction snapshot, so it describes exactly H-1 state.
	// No-op on every block that is not an app-v28 activation.
	if err := app.prepareAppV28StagesForActivation(ctx, req.Height); err != nil {
		return nil, err
	}

	scopedStore := app.badgerStore.BeginConsensusTransaction(app.appV20MutationFaultHook)
	working := app.cloneForAppV20Finalize(scopedStore)
	staged := false
	defer func() {
		if !staged {
			scopedStore.DiscardConsensusTransaction()
		}
	}()
	response, err := working.finalizeBlockUncommitted(ctx, req)
	if err != nil {
		return nil, err
	}
	if txnErr := scopedStore.ConsensusTransactionError(); txnErr != nil {
		return nil, fmt.Errorf("sage: discard poisoned app-v20 FinalizeBlock transaction: %w", txnErr)
	}
	app.pendingAppV20Finalize = &appV20AtomicFinalize{app: working, store: scopedStore}
	staged = true
	return response, nil
}

// finalizeBlockUncommitted contains the historical deterministic state machine.
// CRITICAL: No time.Now(), no map iteration without sorting, no goroutines, and
// no external I/O except the supplied BadgerStore view.
func (app *SageApp) finalizeBlockUncommitted(_ context.Context, req *abcitypes.RequestFinalizeBlock) (*abcitypes.ResponseFinalizeBlock, error) {
	start := time.Now()
	app.logger.Debug().Int64("height", req.Height).Int("txs", len(req.Txs)).Msg("finalizing block")

	// Clear pending writes from previous block
	app.pendingWrites = nil
	app.appV30WorkTxCount = 0
	postAppV20 := app.postAppV20Fork(req.Height)
	strictV20Rules := app.requiresAppV20StrictRulesAt(req.Height)
	atomicBudgetOK := !strictV20Rules || appV20AtomicFinalizeBudget(req.Txs)
	appV30BudgetOK := true
	appV30BudgetCode := appV30GeneratedWriteBudgetCode
	appV30BudgetLog := appV30GeneratedWriteBudgetLog
	if app.postAppV30Fork(req.Height) {
		_, appV30BudgetErr := app.appV30BlockGeneratedWriteEstimate(req.Txs, req.Height)
		if errors.Is(appV30BudgetErr, errAppV30TaintWorkLimitExceeded) {
			appV30BudgetCode = appV30TaintWorkLimitCode
			appV30BudgetLog = errAppV30TaintWorkLimitExceeded.Error()
		} else if appV30BudgetErr != nil && !errors.Is(appV30BudgetErr, errAppV30GeneratedWriteBudgetExceeded) {
			return nil, appV30BudgetErr
		}
		appV30BudgetOK = appV30BudgetErr == nil
	}
	app.appV20StrictFinalize = strictV20Rules
	app.appV20FinalizeTxCount = len(req.Txs)
	app.appV20FinalizeBudgetOK = appV20AtomicFinalizeBudget(req.Txs)
	app.appV20ProposalBootstrapped = false
	defer func() {
		app.appV20StrictFinalize = false
		app.appV20FinalizeTxCount = 0
		app.appV20FinalizeBudgetOK = false
		app.appV20ProposalBootstrapped = false
	}()

	txResults := make([]*abcitypes.ExecTxResult, len(req.Txs))
	appV23ActivationBarrier := false
	if plan, err := app.badgerStore.GetUpgradePlan(); err == nil && plan != nil {
		appV23ActivationBarrier = plan.Name == appV23UpgradeName &&
			plan.TargetAppVersion == 23 && plan.ActivationHeight == req.Height
	}

	for i, rawTx := range req.Txs {
		if appV23ActivationBarrier {
			txResults[i] = &abcitypes.ExecTxResult{
				Code: 96,
				Log:  "app-v23 activation barrier: transactions resume at H+1",
			}
			continue
		}
		parsedTx, err := tx.DecodeTx(rawTx)
		if err != nil {
			txResults[i] = &abcitypes.ExecTxResult{Code: 1, Log: err.Error()}
			continue
		}
		if postAppV20 {
			if err := tx.ActivateMemorySubmitExtensions(
				parsedTx,
				true,
				app.postAppV30Fork(req.Height),
			); err != nil {
				txResults[i] = &abcitypes.ExecTxResult{Code: 1, Log: "invalid memory submit extension"}
				continue
			}
		}
		if strictV20Rules {
			if resourceErr := validateAppV20TxResources(parsedTx); resourceErr != nil {
				txResults[i] = &abcitypes.ExecTxResult{Code: appV20ResourceLimitCode, Log: "app-v20 resource limit: " + resourceErr.Error()}
				continue
			}
		}

		// app-v15 (v11): reject non-canonical tx encodings. DecodeTx tolerates
		// trailing bytes and a few fields have more than one valid wire form (e.g.
		// the co-commit optional-window), so a signed tx is malleable to distinct
		// byte strings - and CometBFT tx-hashes - carrying the SAME signature.
		// EncodeTx emits the one canonical form, so requiring the delivered bytes to
		// re-encode identically pins every accepted tx to a single encoding. Fork-
		// gated: pre-v15 blocks replay with the old lenient behavior (byte-identical
		// AppHash); v15+ enforce canonicalization. Legit txs are built via EncodeTx,
		// so they always pass.
		if app.postAppV15Fork(req.Height) {
			if canon, encErr := tx.EncodeTx(parsedTx); encErr != nil || !bytes.Equal(canon, rawTx) {
				txResults[i] = &abcitypes.ExecTxResult{Code: 1, Log: "non-canonical tx encoding rejected"}
				continue
			}
		}
		if !atomicBudgetOK {
			txResults[i] = &abcitypes.ExecTxResult{Code: appV20AtomicFinalizeBudgetCode, Log: appV20AtomicFinalizeBudgetLog}
			continue
		}
		if !appV30BudgetOK {
			txResults[i] = &abcitypes.ExecTxResult{Code: appV30BudgetCode, Log: appV30BudgetLog}
			continue
		}

		// Use req.Time for deterministic timestamps (NOT time.Now())
		blockTime := req.Time

		result, processErr := app.processAppV30MeteredTx(parsedTx, req.Height, blockTime)
		if processErr != nil {
			return nil, processErr
		}
		txResults[i] = result

		if result.Code == 0 {
			agentID := auth.PublicKeyToAgentID(parsedTx.PublicKey)
			if nonceErr := app.badgerStore.SetNonce(agentID, parsedTx.Nonce); nonceErr != nil {
				app.logger.Error().Err(nonceErr).Msg("failed to update nonce")
			}
		}
	}

	// Governance post-processing: evaluate active proposal after ALL txs are processed.
	// This handles single-block auto-approve (proposal created + quorum in same block).
	var valUpdates []abcitypes.ValidatorUpdate
	var executedProposal *governance.ProposalState
	var invalidatedProposal *governance.ProposalState
	var activeProposalBefore *governance.ProposalState
	var govErr error
	appV30GovernanceStaged := false
	appV30GovernancePendingWrites := len(app.pendingWrites)
	abortAppV30Governance := func() error {
		if !appV30GovernanceStaged {
			return nil
		}
		appV30GovernanceStaged = false
		app.pendingWrites = app.pendingWrites[:appV30GovernancePendingWrites]
		return app.badgerStore.AbortAppV30WriteStage()
	}
	defer func() {
		// An intervening error or panic already discards the enclosing block.
		// Also release its governance stage and speculative mirror writes.
		if appV30GovernanceStaged {
			_ = abortAppV30Governance()
		}
	}()
	postAppV20Governance := app.postAppV20Fork(req.Height)
	app.govEngine.SetMemoryTaintActivationHeight(app.appV30AppliedHeight)
	app.govEngine.SetMemoryTaintGenesisActive(app.freshGenesisAppVersion >= 30)
	freezeValidatorReconfiguration := app.appV20PendingPlanFreezesValidatorReconfiguration()
	var target20ProposalBefore *governance.ProposalState
	if strictV20Rules {
		auditComplete, auditErr := app.appV20LegacyResourceAuditComplete()
		if auditErr != nil {
			return nil, fmt.Errorf("sage: app-v20 atomic audit-marker read failed: %w", auditErr)
		}
		if auditComplete {
			activeBefore, activeErr := app.govEngine.GetActiveProposal()
			if activeErr != nil {
				return nil, fmt.Errorf("sage: app-v20 atomic active-proposal read failed: %w", activeErr)
			}
			if isAppV20CeremonyProposal(activeBefore) {
				target20ProposalBefore = activeBefore
			}
		}
	}
	if !app.appV20ProposalBootstrapped {
		activeBefore, activeErr := app.govEngine.GetActiveProposal()
		if activeErr != nil {
			app.logger.Error().Err(activeErr).Msg("governance active-proposal read failed")
			if strictV20Rules {
				return nil, fmt.Errorf("sage: app-v20 atomic active-proposal read failed: %w", activeErr)
			}
		} else {
			activeProposalBefore = activeBefore
		}
	}
	if !appV30BudgetOK {
		// The generated-write estimator rejected this block before any
		// transaction mutation. Do not let governance post-processing introduce
		// taint state through the back door.
	} else if app.appV20ProposalBootstrapped {
		// The authenticated bootstrap proposal must first commit its audit marker.
		// Governance evaluation begins in the following block, disabling the old
		// single-block auto-approve edge for target-20.
	} else if postAppV20Governance || freezeValidatorReconfiguration {
		if app.postAppV30Fork(req.Height) && activeProposalBefore != nil &&
			activeProposalBefore.Operation == governance.OpMemoryTaint &&
			activeProposalBefore.CreatedHeight > app.appV30AppliedHeight {
			reservation := appV30TaintExecutionEstimate(activeProposalBefore.Payload)
			if reservation > 0 {
				if err := app.badgerStore.BeginAppV30WriteStage(reservation); err != nil {
					return nil, fmt.Errorf("begin app-v30 governance write reservation: %w", err)
				}
				appV30GovernanceStaged = true
			}
		}
		processGovernance := app.govEngine.ProcessBlockValidatedWithInvalidation
		if app.postAppV25Rules(req.Height) {
			processGovernance = app.govEngine.ProcessBlockValidatedWithMemoryLegacyAdoption
		}
		executedProposal, invalidatedProposal, govErr = processGovernance(
			req.Height,
			func(proposal *governance.ProposalState) error {
				if proposal.Operation == governance.OpMemoryHashReanchor {
					_, err := app.validateAppV24MemoryHashReanchorProposal(
						proposal, req.Height, true,
					)
					return err
				}
				if proposal.Operation == governance.OpMemoryLegacyAdopt {
					_, err := app.validateAppV25MemoryLegacyAdoptionProposal(
						proposal, req.Height, true,
					)
					return err
				}
				if proposal.Operation == governance.OpDomainContinuityAdopt {
					_, err := app.validateAppV25DomainContinuityFields(
						proposal.TargetID, proposal.TargetPubKey,
						proposal.TargetPower, proposal.Payload, req.Height,
					)
					return err
				}
				if proposal.Operation == governance.OpMemoryTaint &&
					app.postAppV30Fork(req.Height) &&
					proposal.CreatedHeight > app.appV30AppliedHeight {
					_, err := app.validateAppV30TaintProposal(
						proposal.TargetID,
						proposal.TargetPubKey,
						proposal.TargetPower,
						proposal.Payload,
						req.Height,
					)
					return err
				}
				if !isValidatorSetGovernanceOperation(proposal.Operation) {
					return nil
				}
				if freezeValidatorReconfiguration && !postAppV20Governance {
					return errors.New("validator reconfiguration is frozen while the app-v20 activation plan is pending")
				}
				return app.validateAppV20ValidatorOperation(
					proposal.Operation,
					proposal.TargetID,
					proposal.TargetPubKey,
					proposal.TargetPower,
				)
			},
			func(proposal *governance.ProposalState, validationErr error) bool {
				return proposal.Operation == governance.OpMemoryHashReanchor &&
					appV24MemoryHashReanchorBusinessStateDrift(validationErr) ||
					proposal.Operation == governance.OpMemoryLegacyAdopt &&
						appV25MemoryLegacyAdoptionBusinessStateDrift(validationErr) ||
					proposal.Operation == governance.OpDomainContinuityAdopt &&
						appV25DomainContinuityBusinessStateDrift(validationErr) ||
					proposal.Operation == governance.OpMemoryTaint &&
						errors.Is(validationErr, errAppV30TaintStateDrift)
			},
		)
		if govErr != nil {
			if abortErr := abortAppV30Governance(); abortErr != nil {
				return nil, fmt.Errorf("rollback failed app-v30 governance writes: %w", abortErr)
			}
		}
	} else {
		executedProposal, govErr = app.govEngine.ProcessBlock(req.Height)
	}
	if govErr != nil {
		app.logger.Error().Err(govErr).Msg("governance post-processing failed")
		if strictV20Rules {
			return nil, fmt.Errorf("sage: app-v20 atomic governance post-processing failed: %w", govErr)
		}
	}
	var terminalProjectionProposal *governance.ProposalState
	if govErr == nil && activeProposalBefore != nil &&
		executedProposal == nil && invalidatedProposal == nil {
		terminal, terminalErr := app.govEngine.LoadProposal(activeProposalBefore.ProposalID)
		if terminalErr != nil {
			app.logger.Error().Err(terminalErr).
				Str("proposal_id", activeProposalBefore.ProposalID).
				Msg("governance terminal-proposal read failed")
			if strictV20Rules {
				return nil, fmt.Errorf(
					"sage: app-v20 atomic terminal-proposal %s read failed: %w",
					activeProposalBefore.ProposalID, terminalErr,
				)
			}
		} else if _, mirrors := governanceTerminalProjectionStatus(terminal.Status); mirrors {
			terminalProjectionProposal = terminal
		}
	}
	if target20ProposalBefore != nil && executedProposal == nil {
		activeAfter, activeErr := app.govEngine.GetActiveProposal()
		if activeErr != nil {
			return nil, fmt.Errorf("sage: app-v20 atomic terminal-proposal read failed: %w", activeErr)
		}
		if activeAfter == nil {
			if markerErr := app.badgerStore.DeleteState(appV20LegacyResourceAuditStateKey); markerErr != nil {
				return nil, fmt.Errorf("sage: clear audit marker for terminal app-v20 proposal %s: %w", target20ProposalBefore.ProposalID, markerErr)
			}
		}
	}
	if executedProposal != nil {
		app.logger.Info().
			Str("proposal_id", executedProposal.ProposalID).
			Uint8("operation", uint8(executedProposal.Operation)).
			Str("target", executedProposal.TargetID).
			Msg("governance proposal executed")

		update, applyErr := app.applyGovernanceProposal(executedProposal, req.Height)
		if applyErr != nil {
			if abortErr := abortAppV30Governance(); abortErr != nil {
				return nil, fmt.Errorf("rollback failed app-v30 governance application: %w", abortErr)
			}
			if strictV20Rules {
				return nil, fmt.Errorf("sage: app-v20 atomic governance proposal %s failed to apply: %w", executedProposal.ProposalID, applyErr)
			}
			if app.postAppV20Fork(req.Height) && isValidatorSetGovernanceOperation(executedProposal.Operation) {
				// The validated execution path above makes every expected validator
				// operation infallible until it mutates the set. Never let an
				// unexpected invariant violation commit StatusExecuted without the
				// matching CometBFT update.
				panic(fmt.Sprintf("sage: validated app-v20 governance proposal %s failed to apply: %v", executedProposal.ProposalID, applyErr))
			}
			app.logger.Error().Err(applyErr).Msg("failed to apply governance proposal")
		} else {
			if executedProposal.Operation == governance.OpMemoryHashReanchor ||
				executedProposal.Operation == governance.OpMemoryLegacyAdopt {
				app.canonicalProjectionAuditNeeded = true
			}
			if update != nil {
				valUpdates = append(valUpdates, *update)
			}
		}

		// Buffer offchain status update for Commit
		app.pendingWrites = append(app.pendingWrites, pendingWrite{
			writeType: "gov_status_update",
			data: govStatusUpdateData{
				ProposalID:     executedProposal.ProposalID,
				Status:         string(governance.StatusExecuted),
				ExecutedHeight: req.Height,
			},
		})
	}
	if appV30GovernanceStaged {
		// Keep the reservation open through actual Apply/Expand or Clear/Cleanup,
		// not just the governance vote/status transition above.
		if app.badgerStore.AppV30WriteStageOverflowed() {
			if abortErr := abortAppV30Governance(); abortErr != nil {
				return nil, fmt.Errorf("rollback over-budget app-v30 governance writes: %w", abortErr)
			}
			return nil, fmt.Errorf("app-v30 governance execution exceeded its generated-write reservation")
		}
		if _, finishErr := app.badgerStore.CommitAppV30WriteStage(); finishErr != nil {
			if abortErr := abortAppV30Governance(); abortErr != nil {
				return nil, fmt.Errorf("abort failed app-v30 governance write reservation: %w", abortErr)
			}
			return nil, fmt.Errorf("finish app-v30 governance write reservation: %w", finishErr)
		}
		appV30GovernanceStaged = false
	}

	if invalidatedProposal != nil {
		app.logger.Info().
			Str("proposal_id", invalidatedProposal.ProposalID).
			Uint8("operation", uint8(invalidatedProposal.Operation)).
			Str("target", invalidatedProposal.TargetID).
			Msg("governance proposal rejected after deterministic execution-state drift")
		app.pendingWrites = append(app.pendingWrites, pendingWrite{
			writeType: "gov_status_update",
			data: govStatusUpdateData{
				ProposalID: invalidatedProposal.ProposalID,
				Status:     string(governance.StatusRejected),
			},
		})
	}
	if terminalProjectionProposal != nil {
		app.pendingWrites = append(app.pendingWrites, pendingWrite{
			writeType: "gov_status_update",
			data: govStatusUpdateData{
				ProposalID: terminalProjectionProposal.ProposalID,
				Status:     string(terminalProjectionProposal.Status),
			},
		})
	}

	// Check epoch boundary
	if poe.IsEpochBoundary(req.Height) {
		if epochErr := app.processEpoch(req.Height, req.Time, strictV20Rules); epochErr != nil {
			return nil, fmt.Errorf("sage: app-v20 atomic epoch processing failed: %w", epochErr)
		}
	}

	// v7.5 upgrade plan activation. If a plan is pending and its
	// ActivationHeight matches this block, bump the chain's app
	// version via ConsensusParamUpdates and mark the plan applied.
	// CometBFT applies the new app version at H+1 across every node
	// atomically. Read-then-mark inside FinalizeBlock keeps the
	// transition deterministic across replicas.
	var consensusParamUpdates *cmtproto.ConsensusParams
	plan, planErr := app.badgerStore.GetUpgradePlan()
	if strictV20Rules && planErr != nil && !errors.Is(planErr, store.ErrNoUpgradePlan) {
		return nil, fmt.Errorf("sage: app-v20 atomic upgrade-plan read failed: %w", planErr)
	}
	if planErr == nil && plan != nil && plan.ActivationHeight == req.Height {
		appV20CeremonyPlan := isAppV20CeremonyPlan(plan)
		// The app-v20 quorum approved this exact chain domain in the upgrade
		// payload. Persist it BEFORE atomically consuming the pending plan so a
		// crash can never leave an applied app-v20 record without its domain.
		if appV20CeremonyPlan {
			if plan.Name != appV20UpgradeName || plan.TargetAppVersion != 20 || !isCanonicalAppV20CeremonyDomain(plan.GovernanceDomain) {
				panic(fmt.Sprintf(
					"sage: refuse malformed app-v20 ceremony activation at height %d: name=%q target_app_version=%d governance_domain=%q",
					req.Height,
					plan.Name,
					plan.TargetAppVersion,
					plan.GovernanceDomain,
				))
			}
			if current := app.currentAppVersion(); current != 19 {
				panic(fmt.Sprintf("sage: refuse app-v20 activation at height %d: current committed app version is %d, want 19", req.Height, current))
			}
			if readinessErr := app.appV20ConsensusReadiness(); readinessErr != nil {
				panic(fmt.Sprintf("sage: refuse unsafe app-v20 activation at height %d: %v", req.Height, readinessErr))
			}
			if commitErr := app.validateAppV20ActivationValidatorCommit(req.DecidedLastCommit); commitErr != nil {
				panic(fmt.Sprintf("sage: refuse unsafe app-v20 activation validator commit at height %d: %v", req.Height, commitErr))
			}
			if domainErr := app.ensureGovernanceDelegationDomain(plan.GovernanceDomain); domainErr != nil {
				app.logger.Error().Err(domainErr).Int64("height", req.Height).
					Msg("CRITICAL: failed to materialize app-v20 governance delegation domain")
				panic(fmt.Sprintf("sage: governance delegation domain failed at height %d: %v", req.Height, domainErr))
			}
		}
		if plan.Name == appV21UpgradeName {
			if plan.TargetAppVersion != 21 {
				return nil, fmt.Errorf(
					"sage: refuse malformed app-v21 activation at height %d: target_app_version=%d",
					req.Height, plan.TargetAppVersion,
				)
			}
			if current := app.currentAppVersion(); current != 20 {
				return nil, fmt.Errorf(
					"sage: refuse app-v21 activation at height %d: current committed app version is %d, want 20",
					req.Height, current,
				)
			}
		}
		if plan.Name == appV22UpgradeName {
			if plan.TargetAppVersion != 22 {
				return nil, fmt.Errorf(
					"sage: refuse malformed app-v22 activation at height %d: target_app_version=%d",
					req.Height, plan.TargetAppVersion,
				)
			}
			if current := app.currentAppVersion(); current != 21 {
				return nil, fmt.Errorf(
					"sage: refuse app-v22 activation at height %d: current committed app version is %d, want 21",
					req.Height, current,
				)
			}
			if plan.LineageRepair != "" {
				var lineageHeader struct {
					Schema string `json:"schema"`
				}
				if decodeErr := json.Unmarshal([]byte(plan.LineageRepair), &lineageHeader); decodeErr != nil {
					return nil, fmt.Errorf("sage: refuse app-v22 activation with malformed lineage manifest: %w", decodeErr)
				}
				if lineageHeader.Schema == legacyLineageRepairSchemaV1 {
					if legacyErr := app.validateApprovedLegacyV1LineagePlan(plan); legacyErr != nil {
						return nil, fmt.Errorf("sage: refuse app-v22 activation with mismatched legacy v1 lineage approval: %w", legacyErr)
					}
					if _, ladderErr := app.validatePersistedAppV22PredecessorLadder(); ladderErr != nil {
						return nil, fmt.Errorf("sage: refuse app-v22 activation with invalid legacy v1 predecessor ladder: %w", ladderErr)
					}
				} else if _, _, repairErr := app.validateLegacyLineageRepair(plan.LineageRepair); repairErr != nil {
					return nil, fmt.Errorf("sage: refuse app-v22 activation at height %d: invalid virtual lineage bundle: %w", req.Height, repairErr)
				}
			} else if _, ladderErr := app.validatePersistedAppV22PredecessorLadder(); ladderErr != nil {
				return nil, fmt.Errorf("sage: refuse app-v22 activation at height %d: invalid predecessor ladder: %w", req.Height, ladderErr)
			}
		}
		if plan.Name == appV23UpgradeName {
			if plan.TargetAppVersion != 23 {
				return nil, fmt.Errorf(
					"sage: refuse malformed app-v23 activation at height %d: target_app_version=%d",
					req.Height, plan.TargetAppVersion,
				)
			}
			if current := app.currentAppVersion(); current != 22 {
				return nil, fmt.Errorf(
					"sage: refuse app-v23 activation at height %d: current committed app version is %d, want 22",
					req.Height, current,
				)
			}
			if _, ladderErr := app.validatePersistedAppV23PredecessorLadder(); ladderErr != nil {
				return nil, fmt.Errorf(
					"sage: refuse app-v23 activation at height %d: invalid predecessor ladder: %w",
					req.Height, ladderErr,
				)
			}
			scope, scopeErr := app.governanceDelegationDomain()
			if scopeErr != nil {
				return nil, fmt.Errorf("sage: refuse app-v23 activation without chain scope: %w", scopeErr)
			}
			if rootErr := app.badgerStore.EnsureAppV23Root(hex.EncodeToString(scope), req.Height); rootErr != nil {
				return nil, fmt.Errorf("sage: refuse app-v23 activation without deterministic root: %w", rootErr)
			}
			if stateErr := app.badgerStore.ValidateAppV23State(); stateErr != nil {
				return nil, fmt.Errorf("sage: refuse app-v23 activation with invalid root state: %w", stateErr)
			}
		}
		if plan.Name == appV24UpgradeName {
			if plan.TargetAppVersion != 24 {
				return nil, fmt.Errorf(
					"sage: refuse malformed app-v24 activation at height %d: target_app_version=%d",
					req.Height, plan.TargetAppVersion,
				)
			}
			if current := app.currentAppVersion(); current != 23 {
				return nil, fmt.Errorf(
					"sage: refuse app-v24 activation at height %d: current committed app version is %d, want 23",
					req.Height, current,
				)
			}
			if _, predecessorErr := app.validateAppV24Predecessor(); predecessorErr != nil {
				return nil, fmt.Errorf(
					"sage: refuse app-v24 activation at height %d: invalid predecessor: %w",
					req.Height, predecessorErr,
				)
			}
		}
		if plan.Name == appV25UpgradeName {
			if plan.TargetAppVersion != 25 {
				return nil, fmt.Errorf(
					"sage: refuse malformed app-v25 activation at height %d: target_app_version=%d",
					req.Height, plan.TargetAppVersion,
				)
			}
			if current := app.currentAppVersion(); current != 24 {
				return nil, fmt.Errorf(
					"sage: refuse app-v25 activation at height %d: current committed app version is %d, want 24",
					req.Height, current,
				)
			}
			if _, predecessorErr := app.validateAppV25Predecessor(); predecessorErr != nil {
				return nil, fmt.Errorf(
					"sage: refuse app-v25 activation at height %d: invalid predecessor: %w",
					req.Height, predecessorErr,
				)
			}
		}
		if plan.Name == appV26UpgradeName {
			if plan.TargetAppVersion != 26 {
				return nil, fmt.Errorf(
					"sage: refuse malformed app-v26 activation at height %d: target_app_version=%d",
					req.Height, plan.TargetAppVersion,
				)
			}
			if current := app.currentAppVersion(); current != 25 {
				return nil, fmt.Errorf(
					"sage: refuse app-v26 activation at height %d: current committed app version is %d, want 25",
					req.Height, current,
				)
			}
			if _, predecessorErr := app.validateAppV26Predecessor(); predecessorErr != nil {
				return nil, fmt.Errorf(
					"sage: refuse app-v26 activation at height %d: invalid predecessor: %w",
					req.Height, predecessorErr,
				)
			}
			if migrateErr := app.badgerStore.MigrateAppV26AccessGroupAuthorities(req.Height); migrateErr != nil {
				return nil, fmt.Errorf(
					"sage: refuse app-v26 activation with invalid Access Group state: %w",
					migrateErr,
				)
			}
			if stateErr := app.badgerStore.ValidateAppV23State(); stateErr != nil {
				return nil, fmt.Errorf(
					"sage: refuse app-v26 activation after local RBAC repair: %w",
					stateErr,
				)
			}
		}
		if plan.Name == appV27UpgradeName {
			if plan.TargetAppVersion != 27 {
				return nil, fmt.Errorf(
					"sage: refuse malformed app-v27 activation at height %d: target_app_version=%d",
					req.Height, plan.TargetAppVersion,
				)
			}
			if current := app.currentAppVersion(); current != 26 {
				return nil, fmt.Errorf(
					"sage: refuse app-v27 activation at height %d: current committed app version is %d, want 26",
					req.Height, current,
				)
			}
			if _, predecessorErr := app.validateAppV27Predecessor(); predecessorErr != nil {
				return nil, fmt.Errorf(
					"sage: refuse app-v27 activation at height %d: invalid predecessor: %w",
					req.Height, predecessorErr,
				)
			}
		}
		if plan.Name == appV28UpgradeName {
			if plan.TargetAppVersion != 28 {
				return nil, fmt.Errorf(
					"sage: refuse malformed app-v28 activation at height %d: target_app_version=%d",
					req.Height, plan.TargetAppVersion,
				)
			}
			if current := app.currentAppVersion(); current != 27 {
				return nil, fmt.Errorf(
					"sage: refuse app-v28 activation at height %d: current committed app version is %d, want 27",
					req.Height, current,
				)
			}
			if _, predecessorErr := app.validateAppV28Predecessor(); predecessorErr != nil {
				return nil, fmt.Errorf(
					"sage: refuse app-v28 activation at height %d: invalid predecessor: %w",
					req.Height, predecessorErr,
				)
			}
		}
		if plan.Name == appV29UpgradeName {
			if plan.TargetAppVersion != 29 {
				return nil, fmt.Errorf(
					"sage: refuse malformed app-v29 activation at height %d: target_app_version=%d",
					req.Height, plan.TargetAppVersion,
				)
			}
			if current := app.currentAppVersion(); current != 28 {
				return nil, fmt.Errorf(
					"sage: refuse app-v29 activation at height %d: current committed app version is %d, want 28",
					req.Height, current,
				)
			}
			if _, predecessorErr := app.validateAppV29Predecessor(); predecessorErr != nil {
				return nil, fmt.Errorf(
					"sage: refuse app-v29 activation at height %d: invalid predecessor: %w",
					req.Height, predecessorErr,
				)
			}
		}
		if plan.Name == appV30UpgradeName {
			if plan.TargetAppVersion != 30 {
				return nil, fmt.Errorf(
					"sage: refuse malformed app-v30 activation at height %d: target_app_version=%d",
					req.Height, plan.TargetAppVersion,
				)
			}
			if current := app.currentAppVersion(); current != 29 {
				return nil, fmt.Errorf(
					"sage: refuse app-v30 activation at height %d: current committed app version is %d, want 29",
					req.Height, current,
				)
			}
			if _, predecessorErr := app.validateAppV30Predecessor(); predecessorErr != nil {
				return nil, fmt.Errorf(
					"sage: refuse app-v30 activation at height %d: invalid predecessor: %w",
					req.Height, predecessorErr,
				)
			}
		}
		if plan.Name == appV31UpgradeName {
			if plan.TargetAppVersion != 31 {
				return nil, fmt.Errorf(
					"sage: refuse malformed app-v31 activation at height %d: target_app_version=%d",
					req.Height, plan.TargetAppVersion,
				)
			}
			if current := app.currentAppVersion(); current != 30 {
				return nil, fmt.Errorf(
					"sage: refuse app-v31 activation at height %d: current committed app version is %d, want 30",
					req.Height, current,
				)
			}
			if _, predecessorErr := app.validateAppV31Predecessor(); predecessorErr != nil {
				return nil, fmt.Errorf(
					"sage: refuse app-v31 activation at height %d: invalid predecessor: %w",
					req.Height, predecessorErr,
				)
			}
		}
		// Version-non-regression floor (deterministic on every replica): never
		// commit a consensus version.app lower than the chain's current app
		// version. app-v7 (content-validation) is an INDEPENDENT gate that can be
		// activated out of order relative to the PoE ladder (app-v2..app-v6); a
		// late app-v6 activation after app-v7 would otherwise commit version.app=6
		// while currentAppVersion() already reports 7, and the next CometBFT
		// handshake would see a 7->6 regression and halt every node (the
		// v8.4.1/8.4.2 bug class). On a would-be regression, skip ONLY the version
		// bump — the feature gate below still activates and the plan is still
		// marked applied, so app-v6's behavior turns on without rewinding the
		// committed version. currentAppVersion() reads in-memory fork heights set
		// identically on every node, so this branch is replica-deterministic.
		if plan.TargetAppVersion >= app.currentAppVersion() {
			consensusParamUpdates = &cmtproto.ConsensusParams{
				Version: &cmtproto.VersionParams{App: plan.TargetAppVersion},
			}
		} else {
			app.logger.Error().
				Str("name", plan.Name).
				Uint64("target_app_version", plan.TargetAppVersion).
				Uint64("current_app_version", app.currentAppVersion()).
				Int64("height", req.Height).
				Msg("upgrade plan would regress consensus version.app; skipping the version bump (feature gate still activates) to prevent a handshake halt")
		}
		var markErr error
		if plan.Name == appV22UpgradeName && plan.LineageRepair != "" {
			var lineageHeader struct {
				Schema string `json:"schema"`
			}
			if decodeErr := json.Unmarshal([]byte(plan.LineageRepair), &lineageHeader); decodeErr != nil {
				return nil, decodeErr
			}
			if lineageHeader.Schema == legacyLineageRepairSchemaV1 {
				markErr = app.badgerStore.MarkUpgradeApplied(plan.Name, plan.TargetAppVersion, req.Height)
			} else {
				audit, auditErr := app.legacyLineageRepairAudit(plan.LineageRepair, plan.LineageProposalID, plan.LineageApprovedHeight)
				if auditErr != nil {
					return nil, fmt.Errorf("sage: build app-v22 lineage activation audit: %w", auditErr)
				}
				markErr = app.badgerStore.MarkUpgradeAppliedWithLineageAudit(plan.Name, plan.TargetAppVersion, req.Height, *audit)
			}
		} else {
			markErr = app.badgerStore.MarkUpgradeApplied(plan.Name, plan.TargetAppVersion, req.Height)
		}
		if markErr != nil {
			app.logger.Error().Err(markErr).
				Str("name", plan.Name).
				Uint64("target_app_version", plan.TargetAppVersion).
				Int64("height", req.Height).
				Msg("failed to mark upgrade applied — chain state will be inconsistent with audit trail")
			if strictV20Rules {
				return nil, fmt.Errorf("sage: app-v20 atomic mark upgrade %s applied: %w", plan.Name, markErr)
			}
		}
		if plan.Name == v8UpgradeName {
			app.v8AppliedHeight = req.Height
		}
		if plan.Name == v8_2UpgradeName {
			app.v8_2AppliedHeight = req.Height
		}
		if plan.Name == v8_3UpgradeName {
			app.v8_3AppliedHeight = req.Height
		}
		if plan.Name == v8_4UpgradeName {
			app.v8_4AppliedHeight = req.Height
		}
		if plan.Name == v8_5UpgradeName {
			app.v8_5AppliedHeight = req.Height
		}
		if plan.Name == appV7UpgradeName {
			app.appV7AppliedHeight = req.Height
		}
		if plan.Name == appV8UpgradeName {
			app.appV8AppliedHeight = req.Height
		}
		if plan.Name == appV9UpgradeName {
			app.appV9AppliedHeight = req.Height
		}
		if plan.Name == appV10UpgradeName {
			app.appV10AppliedHeight = req.Height
		}
		if plan.Name == appV13UpgradeName {
			app.appV13AppliedHeight = req.Height
		}
		if plan.Name == appV14UpgradeName {
			app.appV14AppliedHeight = req.Height
		}
		if plan.Name == appV15UpgradeName {
			app.appV15AppliedHeight = req.Height
		}
		if plan.Name == appV16UpgradeName {
			app.appV16AppliedHeight = req.Height
		}
		if plan.Name == appV17UpgradeName {
			app.appV17AppliedHeight = req.Height
		}
		if plan.Name == appV18UpgradeName {
			app.appV18AppliedHeight = req.Height
		}
		if plan.Name == appV19UpgradeName {
			app.appV19AppliedHeight = req.Height
		}
		if appV20CeremonyPlan {
			app.appV20AppliedHeight = req.Height
		}
		if plan.Name == appV21UpgradeName {
			app.appV21AppliedHeight = req.Height
		}
		if plan.Name == appV22UpgradeName {
			app.appV22AppliedHeight = req.Height
		}
		if plan.Name == appV23UpgradeName {
			app.appV23AppliedHeight = req.Height
		}
		if plan.Name == appV24UpgradeName {
			app.appV24AppliedHeight = req.Height
		}
		if plan.Name == appV25UpgradeName {
			app.appV25AppliedHeight = req.Height
		}
		if plan.Name == appV26UpgradeName {
			app.appV26AppliedHeight = req.Height
		}
		if plan.Name == appV27UpgradeName {
			app.appV27AppliedHeight = req.Height
		}
		if plan.Name == appV28UpgradeName {
			app.appV28AppliedHeight = req.Height
			// The index is committed by the rule that takes effect at H+1, so
			// the promoted root must be in place by the end of this block. It
			// is written inside this transaction together with the applied
			// record: a node that crashes before Commit re-executes H from the
			// still-pending plan and promotes again, and a node that committed
			// has both or neither.
			if promoteErr := app.promoteAppV28Indexes(req.Height); promoteErr != nil {
				return nil, fmt.Errorf("sage: refuse app-v28 activation at height %d: %w", req.Height, promoteErr)
			}
		}
		if plan.Name == appV29UpgradeName {
			app.appV29AppliedHeight = req.Height
		}
		if plan.Name == appV30UpgradeName {
			app.appV30AppliedHeight = req.Height
		}
		if plan.Name == appV31UpgradeName {
			app.appV31AppliedHeight = req.Height
		}
		if plan.Name == appV12UpgradeName {
			app.appV12AppliedHeight = req.Height
		}
		if plan.Name == appV11UpgradeName {
			app.appV11AppliedHeight = req.Height
			// app-v11 disables the per-node SQL admin bootstrap (#36). Establish a
			// deterministic on-chain chain-admin at the activation block so the chain
			// is never left admin-less afterward (#35). Pure function of committed
			// consensus state — never per-node SQL — so every replica computes the
			// identical write and the AppHash stays in lockstep.
			app.materializeAppV11Admin(req.Height)
		}
		// Keep the PoE fork gates monotonic if this activation jumped past an
		// intermediate version (e.g. straight to app-v5) — backfill any unset
		// lower gate so postV8_4Fork ⟹ postV8_3Fork ⟹ … holds. No-op for a
		// sequentially-upgraded chain. See reconcilePoEForkMonotonicity.
		app.reconcilePoEForkMonotonicity()
		// Two diagnostics for the two ceilings, in the order they diverge.
		//
		// 1. Above the auto-vote ceiling but within what this binary can execute:
		// a deliberately dormant gate activated through an explicit
		// quorum-approved plan (the path app-v28 took while its evidence was
		// pending). Nothing halts — currentAppVersion() reports the gate — but
		// every node's auto-voter abstains from here on, so surface the state
		// instead of leaving it to be discovered from vote silence.
		//
		// 2. Above maxCompiledAppVersion: this activation commits an app version
		// this binary has no compiled fork gate for, and the node WILL halt on
		// its next CometBFT handshake (consensus version.app outruns
		// currentAppVersion()). Surface it loudly so the operator sees a clear
		// cause instead of a cryptic handshake-version mismatch. (The auto-vote
		// readiness gate normally prevents an unsupported upgrade from ever
		// reaching quorum; this catches a hand-voted or forced plan.)
		if plan.TargetAppVersion > maxSupportedAppVersion {
			app.logger.Warn().
				Str("name", plan.Name).
				Uint64("target_app_version", plan.TargetAppVersion).
				Uint64("max_supported_app_version", maxSupportedAppVersion).
				Int64("height", req.Height).
				Msg("activated upgrade exceeds this binary's auto-vote ceiling — the auto-voter abstains on it from here on; confirm the activation was intended and that this binary carries the gate")
		}
		if plan.TargetAppVersion > maxCompiledAppVersion {
			app.logger.Error().
				Str("name", plan.Name).
				Uint64("target_app_version", plan.TargetAppVersion).
				Uint64("max_compiled_app_version", maxCompiledAppVersion).
				Int64("height", req.Height).
				Msg("ACTIVATED UPGRADE EXCEEDS THIS BINARY'S HIGHEST COMPILED APP VERSION — node will halt on restart; deploy a binary that supports this app version")
		}
		app.logger.Info().
			Str("name", plan.Name).
			Uint64("target_app_version", plan.TargetAppVersion).
			Int64("height", req.Height).
			Msg("upgrade activated — app version takes effect at H+1")
	} else if planErr != nil && !errors.Is(planErr, store.ErrNoUpgradePlan) {
		app.logger.Error().Err(planErr).Msg("failed to read upgrade plan")
	} else if target, ok := app.appliedUpgradeTargetAtHeight(req.Height); ok {
		// Crash-replay of an activation block (v10.5.1 review finding):
		// MarkUpgradeApplied durably deleted the plan and wrote the audit
		// record DURING the original FinalizeBlock — BadgerDB commits
		// independently of ABCI Commit — so if the node crashed before Commit,
		// the replayed H_act finds no pending plan and would silently drop the
		// version.app bump that every non-crashed replica emitted. Re-emit it
		// from the audit trail. Deterministic: the audit record is committed
		// consensus state, and the regression-floor check below coincides with
		// the original execution's (currentAppVersion() already includes this
		// activation via the boot-time refresh*Fork, so target >= current iff
		// the original emitted the bump).
		if target >= app.currentAppVersion() {
			consensusParamUpdates = &cmtproto.ConsensusParams{
				Version: &cmtproto.VersionParams{App: target},
			}
			app.logger.Warn().
				Uint64("target_app_version", target).
				Int64("height", req.Height).
				Msg("re-emitting version.app bump for a replayed activation block (crash recovery)")
		}
	}

	// A replayed activation must find the app-v20 domain that was persisted
	// before the pending plan was consumed above. Missing state is consensus
	// corruption, not a condition under which the gateway may invent a domain.
	if app.appV20AppliedHeight == req.Height {
		if _, domainErr := app.governanceDelegationDomain(); domainErr != nil {
			app.logger.Error().Err(domainErr).Int64("height", req.Height).
				Msg("CRITICAL: applied app-v20 is missing its governance delegation domain")
			panic(fmt.Sprintf("sage: applied app-v20 has no governance delegation domain at height %d: %v", req.Height, domainErr))
		}
	}

	// Update state
	app.state.Height = req.Height

	// app-v28: fold this block's public-memory writes into the promoted index
	// before the AppHash is computed, so the composite root committed at the
	// end of this block describes this block's state and not the previous one.
	if syncErr := app.syncAppV28IndexesForBlock(req.Height); syncErr != nil {
		return nil, fmt.Errorf("sage: %w", syncErr)
	}

	// Compute deterministic AppHash under the hash rule in force at this
	// height. The rules REPLACE each other, newest first:
	//   app-v28 (composite): the app-v13 rule over the legacy state WITHOUT the
	//     public-memory index nodes, composed with the sparse public-memory
	//     root those nodes commit to. The index leaves the legacy tree and
	//     enters through the composite rule, so the two halves cannot disagree.
	//   app-v13 (narrow): excludes exactly the three SaveState bookkeeping
	//     keys — the corrected issue-#40 rule. Idle fixed point, full hash
	//     cover over gov:*/vote:*/sentinel state.
	//   app-v12 (broad, FLAWED, superseded): excludes the whole state:
	//     prefix. Selected only for the v12-era height range so those blocks
	//     replay byte-identically.
	//   legacy: everything included (hash never reaches a fixed point —
	//     the original issue-#40 behavior, kept for pre-v12 replay).
	// Each activation block H_act itself still hashes under the previous
	// rule (strict-> gates), so the flip lands at H_act+1.
	// The precedence itself lives in selectAppHashRule so this path and the
	// state-sync verification paths cannot disagree about which rule is in
	// force at a height; the predicate helpers above remain the readable
	// names for the individual gates.
	appHash, err := computeAppHashForRule(
		app.badgerStore,
		selectAppHashRule(req.Height, app.appHashRuleInputsFromApp()),
	)
	if err != nil {
		// A node that cannot compute the canonical hash MUST NOT invent one:
		// the old computeBlockHash fallback committed a per-node hash that
		// silently diverged from every healthy replica (review finding,
		// v10.5.1). Halting matches Commit's offchain-flush failure policy —
		// crash, let the operator fix the I/O fault, and replay the block.
		app.logger.Error().Err(err).Int64("height", req.Height).
			Msg("CRITICAL: AppHash computation failed — halting instead of committing a divergent fallback hash")
		panic(fmt.Sprintf("sage: AppHash computation failed at height %d: %v", req.Height, err))
	}
	app.state.AppHash = appHash

	metrics.FinalizeBlockDuration.Observe(time.Since(start).Seconds())

	return &abcitypes.ResponseFinalizeBlock{
		TxResults:             txResults,
		AppHash:               appHash,
		ValidatorUpdates:      valUpdates,
		ConsensusParamUpdates: consensusParamUpdates,
	}, nil
}

func governanceTerminalProjectionStatus(status governance.ProposalStatus) (string, bool) {
	switch status {
	case governance.StatusRejected, governance.StatusExpired:
		return string(status), true
	default:
		// Executed and cancelled already have their own transaction-owned SQL
		// writes. Mirroring them here would create duplicate pending writes.
		return "", false
	}
}

// processTx handles a single transaction deterministically.
func (app *SageApp) processTx(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	// app-v8: verify the tx's outer Ed25519 signature in the CONSENSUS path, not
	// only in CheckTx. CheckTx (mempool admission) is advisory — a Byzantine block
	// proposer can place txs into a block that never passed any honest node's
	// CheckTx. Without this gate FinalizeBlock would EXECUTE a forged tx (e.g. an
	// UpgradePropose or GovVote bearing a victim's PublicKey but signed by the
	// attacker), letting a single proposer forge governance proposals and votes and
	// drive the 2/3 quorum that app-v8 relies on. tx.VerifyTx is the identical check
	// CheckTx runs (app.go CheckTx) and is deterministic (EncodeTx + SHA-256 +
	// ed25519.Verify), so every replica reaches the same verdict.
	//
	// Gating: each consensus-security check rides the OR of its own gate and every
	// HIGHER independent security gate, because a higher app version subsumes the
	// lower's rules. The independent feature gates (app-v7/v8/v9) are NOT a
	// monotonic ladder and governance MAY skip-activate a higher one without the
	// lower (the upgrade-propose regression guard only checks target >
	// currentAppVersion()). If the sig-verify were gated on postAppV8Fork ALONE, a
	// chain that activated app-v9 without app-v8 would report version 9 yet skip
	// BOTH this check and the app-v9 nonce check below — silently disabling forgery
	// AND replay protection on a chain advertising the strongest hardening. So:
	//   sig-verify  fires on app-v8 OR app-v9   (forgery protection)
	//   nonce check fires on app-v9             (replay protection)
	// On every chain today appV9AppliedHeight==0, so each `|| postAppV9Fork`
	// collapses to the v9.0.0 behaviour and historical blocks replay byte-identically.
	postV9 := app.postAppV9Rules(height)
	if app.postAppV8Rules(height) {
		if valid, err := tx.VerifyTx(parsedTx); err != nil || !valid {
			return &abcitypes.ExecTxResult{Code: 2, Log: "invalid tx signature (rejected in consensus path)"}
		}
		// app-v9: enforce nonce/replay protection in the CONSENSUS path, not only
		// in CheckTx. The app-v8 sig-verification above stops a Byzantine proposer
		// from FORGING a tx; this stops it from REPLAYING a victim's own
		// previously-valid signed tx. The check is byte-for-byte the same predicate
		// CheckTx runs (app.go CheckTx) so the two paths never disagree on an
		// honest tx, and it reads only BadgerDB (GetNonce), so every replica reaches
		// the same verdict deterministically.
		//
		// Ordering safety (the reason this was deferred from app-v8): a strict
		// "nonce must exceed the highest burned" rule is order-sensitive, and the
		// in-process app-validators fire BURSTS of votes (one tx per pending memory,
		// UnixNano nonces). Under an honest proposer this is safe — CometBFT's FIFO
		// mempool reaps a single sender's txs in broadcast order, i.e. ascending
		// nonce, so every tx in the burst passes. Under a Byzantine proposer that
		// reorders a sender's txs to drop some, the proposer gains NO new power: it
		// could already drop those same txs by simply omitting them from the block
		// (censorship >= reorder-drop). So this gate only ever REJECTS true replays;
		// it never costs liveness an honest network would have had.
		if postV9 {
			// Nonce 0 is a permanently-invalid sentinel. The replay predicate below
			// disables itself when the stored nonce is 0 (the legitimate first-tx
			// exemption), and SetNonce(0) would keep it 0 forever — so a nonce-0 tx
			// would be replayable indefinitely. No production producer emits nonce 0
			// (all use MonotonicNonce / UnixNano, always large+positive), so this
			// rejects nothing that ever committed; it just closes the hole that
			// app-v9 would otherwise elevate to a consensus invariant.
			if parsedTx.Nonce == 0 {
				metrics.TxRejectedTotal.WithLabelValues("replay_nonce_consensus").Inc()
				return &abcitypes.ExecTxResult{Code: 4, Log: "nonce 0 not permitted (rejected in consensus path)"}
			}
			agentID := auth.PublicKeyToAgentID(parsedTx.PublicKey)
			currentNonce, nerr := app.badgerStore.GetNonce(agentID)
			if nerr != nil {
				return &abcitypes.ExecTxResult{Code: 4, Log: fmt.Sprintf("nonce lookup error: %v", nerr)}
			}
			if parsedTx.Nonce <= currentNonce && currentNonce > 0 {
				metrics.TxRejectedTotal.WithLabelValues("replay_nonce_consensus").Inc()
				return &abcitypes.ExecTxResult{Code: 4, Log: fmt.Sprintf("nonce too low: got %d, expected > %d (rejected in consensus path)", parsedTx.Nonce, currentNonce)}
			}
		}
	}

	// app-v17: a REST node may outer-sign on behalf of a different agent, so
	// the historical proof check alone is insufficient: it authenticates an
	// agent but not the action. Bind the exact signed HTTP request to the
	// type-specific payload, enforce freshness using deterministic block time,
	// and consume the proof once in consensus state before any handler mutates
	// state. Same-key node-originated transactions are already action-bound by
	// the outer signature and app-v9 nonce and bypass this delegated-only gate.
	if app.postAppV17Rules(height) {
		if proofErr := app.enforceDelegatedAgentProofForFork(
			parsedTx, blockTime, true,
			app.postAppV20Fork(height), app.postAppV22Rules(height),
			app.postAppV23Rules(height), app.postAppV27Rules(height), app.postAppV30Fork(height),
		); proofErr != nil {
			metrics.TxRejectedTotal.WithLabelValues("agent_proof_binding_consensus").Inc()
			return &abcitypes.ExecTxResult{Code: 109, Log: fmt.Sprintf("agent proof rejected: %v", proofErr)}
		}
	}
	if elevationErr := app.enforceAppV23ControlElevation(parsedTx, height); elevationErr != nil {
		return appV23ControlDenied()
	}

	switch parsedTx.Type {
	case tx.TxTypeMemorySubmit:
		return app.processMemorySubmit(parsedTx, height, blockTime)
	case tx.TxTypeMemoryVote:
		return app.processMemoryVote(parsedTx, height, blockTime)
	case tx.TxTypeMemoryChallenge:
		return app.processMemoryChallenge(parsedTx, height, blockTime)
	case tx.TxTypeMemoryCorroborate:
		return app.processMemoryCorroborate(parsedTx, height, blockTime)
	case tx.TxTypeAccessRequest:
		return app.processAccessRequest(parsedTx, height, blockTime)
	case tx.TxTypeAccessGrant:
		return app.processAccessGrant(parsedTx, height, blockTime)
	case tx.TxTypeAccessRevoke:
		return app.processAccessRevoke(parsedTx, height, blockTime)
	case tx.TxTypeAccessQuery:
		return app.processAccessQuery(parsedTx, height, blockTime)
	case tx.TxTypeDomainRegister:
		return app.processDomainRegister(parsedTx, height, blockTime)
	case tx.TxTypeOrgRegister:
		return app.processOrgRegister(parsedTx, height, blockTime)
	case tx.TxTypeOrgAddMember:
		return app.processOrgAddMember(parsedTx, height, blockTime)
	case tx.TxTypeOrgRemoveMember:
		return app.processOrgRemoveMember(parsedTx, height, blockTime)
	case tx.TxTypeOrgSetClearance:
		return app.processOrgSetClearance(parsedTx, height, blockTime)
	case tx.TxTypeFederationPropose:
		return app.processFederationPropose(parsedTx, height, blockTime)
	case tx.TxTypeFederationApprove:
		return app.processFederationApprove(parsedTx, height, blockTime)
	case tx.TxTypeFederationRevoke:
		return app.processFederationRevoke(parsedTx, height, blockTime)
	case tx.TxTypeDeptRegister:
		return app.processDeptRegister(parsedTx, height, blockTime)
	case tx.TxTypeDeptAddMember:
		return app.processDeptAddMember(parsedTx, height, blockTime)
	case tx.TxTypeDeptRemoveMember:
		return app.processDeptRemoveMember(parsedTx, height, blockTime)
	case tx.TxTypeAgentRegister:
		return app.processAgentRegister(parsedTx, height, blockTime)
	case tx.TxTypeAgentUpdate:
		return app.processAgentUpdate(parsedTx, height, blockTime)
	case tx.TxTypeAgentSetPermission:
		return app.processAgentSetPermission(parsedTx, height, blockTime)
	case tx.TxTypeMemoryReassign:
		return app.processMemoryReassign(parsedTx, height, blockTime)
	case tx.TxTypeGovPropose:
		return app.processGovPropose(parsedTx, height, blockTime)
	case tx.TxTypeGovVote:
		return app.processGovVote(parsedTx, height, blockTime)
	case tx.TxTypeGovCancel:
		return app.processGovCancel(parsedTx, height, blockTime)
	case tx.TxTypeUpgradePropose:
		return app.processUpgradePropose(parsedTx, height, blockTime)
	case tx.TxTypeUpgradeCancel:
		return app.processUpgradeCancel(parsedTx, height, blockTime)
	case tx.TxTypeUpgradeRevert:
		return app.processUpgradeRevert(parsedTx, height, blockTime)
	case tx.TxTypeDomainReassign:
		return app.processDomainReassign(parsedTx, height, blockTime)
	case tx.TxTypeCoCommitSubmit:
		return app.processCoCommitSubmit(parsedTx, height, blockTime)
	case tx.TxTypeCoCommitAttest:
		return app.processCoCommitAttest(parsedTx, height, blockTime)
	case tx.TxTypeCrossFedSet:
		return app.processCrossFedSet(parsedTx, height, blockTime)
	case tx.TxTypeCrossFedRevoke:
		return app.processCrossFedRevoke(parsedTx, height, blockTime)
	case tx.TxTypeMemoryReinstate:
		return app.processMemoryReinstate(parsedTx, height, blockTime)
	case tx.TxTypeLocalAgentApprove:
		return app.processLocalAgentApprove(parsedTx, height, blockTime)
	case tx.TxTypeAgentRoleChange:
		return app.processAgentRoleChangeV23(parsedTx, height, blockTime)
	case tx.TxTypeAccessGroupMutate:
		return app.processAccessGroupMutateV23(parsedTx, height, blockTime)
	case tx.TxTypeRootCredentialRotate:
		return app.processRootCredentialRotateV23(parsedTx, height, blockTime)
	case tx.TxTypeMemoryTaintWork:
		return app.processMemoryTaintWork(parsedTx, height)
	default:
		return &abcitypes.ExecTxResult{Code: 10, Log: "unknown tx type"}
	}
}

// parseOutcomeClass extracts the outcome_class routing key from a content body.
// It is a pure function of the input bytes and is fail-SAFE, not fail-open.
//
// Two hardenings over the naive envelope decode that close a fail-open routing hole:
//   - It decodes ONLY outcome_class and ignores every sibling envelope field, so
//     a malformed sibling — a float/string/overflowing schema_version, etc. — can
//     no longer abort the whole Unmarshal and null the route. (The old struct
//     carried a `SchemaVersion int` that was never read here yet, by type-checking,
//     let any non-int value bypass the gate by forcing this to "".)
//   - It unwraps a top-level single-element JSON array first, matching the rest of
//     the body-reading stack, so a "[ {…} ]" body routes by its real class instead
//     of failing the object decode.
//
// On any error it returns "" — which, for a CLOSED domain, the registry treats as
// an unregistered class and REJECTS rather than passing through. Deterministic
// across all validators.
func parseOutcomeClass(content string) string {
	var env struct {
		OutcomeClass string `json:"outcome_class"`
	}
	if err := json.Unmarshal([]byte(unwrapSingleElementJSONArray(content)), &env); err != nil {
		return ""
	}
	return env.OutcomeClass
}

// unwrapSingleElementJSONArray returns the inner element of a top-level
// single-element JSON array ("[ {…} ]" => "{…}"); for any other shape (object,
// empty, non-JSON, multi-element array) it returns content unchanged. Pure
// function of the bytes. The router and SAGE's body readers must resolve the
// SAME routing key — a body the readers unwrap to one object would otherwise
// null the route here and bypass the gate.
func unwrapSingleElementJSONArray(content string) string {
	trimmed := strings.TrimSpace(content)
	if trimmed == "" || trimmed[0] != '[' {
		return content
	}
	var arr []json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &arr); err != nil || len(arr) != 1 {
		return content
	}
	return string(arr[0])
}

// txMemoryTypeToString converts the wire-format MemoryType (uint8) to the model string.
func txMemoryTypeToString(mt tx.MemoryType) string {
	switch mt {
	case tx.MemoryTypeFact:
		return string(memory.TypeFact)
	case tx.MemoryTypeObservation:
		return string(memory.TypeObservation)
	case tx.MemoryTypeInference:
		return string(memory.TypeInference)
	case tx.MemoryTypeTask:
		return string(memory.TypeTask)
	default:
		return string(memory.TypeFact)
	}
}

// voteDecisionToString converts the wire-format VoteDecision (uint8) to a string.
func voteDecisionToString(d tx.VoteDecision) string {
	switch d {
	case tx.VoteDecisionAccept:
		return "accept"
	case tx.VoteDecisionReject:
		return "reject"
	case tx.VoteDecisionAbstain:
		return "abstain"
	default:
		return "reject"
	}
}

// sharedDomains are reserved catch-all domain names writable by any authenticated agent.
// They are never auto-registered with an owner, so ownership cannot be "captured" on first write.
var sharedDomains = map[string]struct{}{
	"general": {},
	"self":    {},
	"meta":    {},
}

// sharedDomainPrefixes match cross-cutting domain families that follow the
// same "no single owner" semantics as the entries in sharedDomains. Any domain
// whose name begins with one of these prefixes is treated as shared and is
// never auto-registered. Used for SAGE-meta domains like `sage-debugging`,
// `sage-development`, `sage-rbac-debug`, etc., which are conceptually
// network-wide rather than agent-owned and got captured by whichever agent
// happened to write first after a chain reset (see internal post-mortem on
// post-chain-reset domain ownership capture).
var sharedDomainPrefixes = []string{
	"sage-",
}

// isSharedDomainStatic encodes the compile-time shared-domain rules (the
// explicit set + sage-* prefix). Pre-fork it's the entire decision; post-fork
// it's the first leg of the hybrid check used by SageApp.isSharedDomain.
//
// Kept as a package-level function (not a method) so it can be unit-tested
// independently of a live SageApp instance and so the pre-fork code path
// stays byte-identical to v7.1.1.
func isSharedDomainStatic(name string) bool {
	if _, ok := sharedDomains[name]; ok {
		return true
	}
	for _, p := range sharedDomainPrefixes {
		if strings.HasPrefix(name, p) {
			return true
		}
	}
	return false
}

// isSharedDomain is the v8.0 hybrid shared-domain predicate. Pre-fork it
// behaves exactly like the static rule set (so replay of pre-fork blocks is
// byte-identical to v7.1.1). Post-fork it additionally honours the on-chain
// shared_domain:<name> sentinel that TxTypeDomainReassign writes when
// OpenToShared=true — letting governance promote a domain to shared without
// shipping a binary release.
//
// height is the BLOCK height of the tx currently being processed; the
// caller passes it through so the gate stays deterministic across replicas
// (no implicit reads of mutable app state).
func (app *SageApp) isSharedDomain(name string, height int64) bool {
	if isSharedDomainStatic(name) {
		return true
	}
	if app.postV8Fork(height) {
		v, _ := app.badgerStore.GetState("shared_domain:" + name)
		if len(v) > 0 {
			return true
		}
	}
	return false
}

func (app *SageApp) processMemorySubmit(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	submit := parsedTx.MemorySubmit
	if submit == nil {
		return &abcitypes.ExecTxResult{Code: 11, Log: "missing memory submit payload"}
	}
	if len(submit.DerivedFrom) > 0 && !app.postAppV30Fork(height) {
		return &abcitypes.ExecTxResult{Code: 10, Log: "derived_from extension is not active"}
	}
	if app.postAppV23Rules(height) {
		if err := store.ValidateAppV23DomainName(submit.DomainTag); err != nil {
			return &abcitypes.ExecTxResult{Code: 11, Log: "invalid memory domain: " + err.Error()}
		}
	}
	if app.postAppV24Rules(height) {
		if err := validateAppV24MemorySubmitHash(submit); err != nil {
			return &abcitypes.ExecTxResult{Code: 11, Log: "memory submit rejected: " + err.Error()}
		}
	}
	if app.postAppV20Fork(height) {
		if err := memorytags.ValidateCanonical(submit.Tags); err != nil {
			return &abcitypes.ExecTxResult{Code: 19, Log: "memory tags are not canonical: " + err.Error()}
		}
	}

	// Verify agent identity on-chain via embedded Ed25519 proof.
	credentialID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 11, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	var appV23Root *store.AppV23RootState
	var appV23Role *store.AppV23RoleState
	if app.postAppV23Rules(height) {
		root, enrollment, role, actorErr := app.appV23Actor(credentialID)
		if errors.Is(actorErr, store.ErrAppV23NeedsApproval) {
			return appV23Denial(authzdenial.CodePrincipalPendingReview)
		}
		if actorErr != nil || enrollment == nil ||
			uint8(submit.Classification) > enrollment.Clearance {
			return appV23ControlDenied()
		}
		if readinessErr := app.requireAppV24ForDirectGenesisCompanion(enrollment, height); readinessErr != nil {
			return &abcitypes.ExecTxResult{Code: 11, Log: "memory submit rejected: " + readinessErr.Error()}
		}
		appV23Root = root
		appV23Role = role
	}
	agentCapabilities, capabilityErr := app.agentCapabilitiesAt(credentialID, height)
	if capabilityErr != nil {
		return &abcitypes.ExecTxResult{Code: 11, Log: "access denied: " + capabilityErr.Error()}
	}
	v23WriteAllowed := false
	if app.postAppV23Rules(height) && submit.DomainTag != "" {
		allowed, denialCode, decisionErr := app.appV23DomainDecision(
			parsedTx, credentialID, submit.DomainTag, store.AppV23VerbWrite, height, blockTime,
		)
		if decisionErr != nil {
			return appV23ControlDenied()
		}
		if denialCode != "" {
			return appV23Denial(denialCode)
		}
		v23WriteAllowed = allowed
	}
	authorityID, err := app.appV23PrincipalIDForCredential(credentialID, height)
	if err != nil {
		return appV23ControlDenied()
	}
	var (
		appV30Signers      []store.AppV30ProvenanceSigner
		appV30MemoryID     string
		appV30LocalChainID string
	)
	if app.postAppV30Fork(height) {
		appV30MemoryID = memoryIDForSubmit(submit, height, credentialID)
		appV30Signers, err = app.appV30ProvenanceSigners(
			credentialID,
			authorityID,
			height,
		)
		if err != nil {
			return appV23ControlDenied()
		}
		if provenanceErr := app.badgerStore.ValidateAppV30Provenance(
			appV30MemoryID,
			appV30Signers,
		); provenanceErr != nil {
			return &abcitypes.ExecTxResult{
				Code: 11,
				Log:  "memory submit rejected: " + provenanceErr.Error(),
			}
		}
		appV30LocalChainID, err = app.preflightAppV30Admission(
			parsedTx, credentialID, appV30MemoryID, submit.DerivedFrom,
			appV30Signers, height, blockTime,
		)
		if err != nil {
			return &abcitypes.ExecTxResult{Code: 11, Log: "app-v30 admission rejected: " + err.Error()}
		}
	}
	taskIdempotency, err := app.appV23TaskIdempotencyForSubmit(
		parsedTx, authorityID, credentialID, height,
	)
	if err != nil {
		if errors.Is(err, store.ErrAppV23TaskIdempotencyConflict) {
			return &abcitypes.ExecTxResult{Code: 17, Log: err.Error()}
		}
		return &abcitypes.ExecTxResult{Code: 17, Log: "task idempotency rejected: " + err.Error()}
	}
	if app.postAppV23Rules(height) && submit.MemoryType == tx.MemoryTypeTask {
		currentRoot := appV23Root != nil && credentialID == appV23Root.CredentialID
		hasAgentRequest := len(parsedTx.AgentRequest) != 0
		switch {
		case currentRoot && (hasAgentRequest || taskIdempotency != nil):
			return &abcitypes.ExecTxResult{
				Code: 17,
				Log:  "app-v23 CEREBRUM Root tasks must remain unassigned and must not carry an agent assignment request",
			}
		case currentRoot:
			// The current Root may create an intentionally unassigned human
			// task through the localhost-only CEREBRUM operator route.
		case taskIdempotency != nil:
			// An ordinary current local agent gets an exact durable assignee
			// from the signed task binding below.
		case hasAgentRequest:
			return &abcitypes.ExecTxResult{
				Code: 17,
				Log:  "app-v23 agent task request is missing its signed idempotency assignment intent",
			}
		case appV23Role == nil ||
			appV23Role.Role != store.AppV23RoleAdmin ||
			parsedTx.LocalElevation == nil:
			return &abcitypes.ExecTxResult{
				Code: 17,
				Log:  "app-v23 ordinary-agent tasks require a signed idempotency assignment intent",
			}
			// A current-generation local Admin may create an intentionally
			// unassigned human task only through the localhost CEREBRUM route. The
			// central elevation gate has already authenticated and consumed this
			// proof before processMemorySubmit is reached.
		}
	}
	if taskIdempotency != nil && taskIdempotency.isReplay {
		return &abcitypes.ExecTxResult{
			Code: 0,
			Data: []byte(taskIdempotency.binding.MemoryID),
			Log:  fmt.Sprintf("memory %s already submitted (idempotent replay)", taskIdempotency.binding.MemoryID),
		}
	}
	// App-v23 Root handover rotates provenance forward: authorization and
	// domain ownership remain attached to the immutable Root principal, while
	// every newly created memory records the exact authenticated credential
	// generation that signed it. Historical authorship is never rewritten.
	agentID := credentialID

	// app-v16: a memory MUST carry a domain. Pre-app-v16 an empty domain_tag created
	// a domainless memory (no memdomain: key) that could never be deprecated — the
	// legacy state this fork remediates. Reject it at submit so it cannot recur.
	// (The REST submit handler already requires a domain; this closes the raw-tx
	// path.) Fork-gated (postAppV16Rules, strict >) and placed BEFORE any write, so
	// pre-fork blocks replay byte-identically.
	if app.postAppV16Rules(height) && submit.DomainTag == "" {
		return &abcitypes.ExecTxResult{Code: 11, Log: "memory submit rejected: a non-empty domain_tag is required (app-v16)"}
	}

	// Domain write-access check: if the domain has a registered owner, verify the agent has write access.
	// If the domain doesn't exist, auto-register it with the submitting agent as owner.
	// Reserved shared domains (e.g. "general", "self") are writable by any authenticated agent
	// and are never auto-registered — they are conventional catch-alls without single-owner semantics.
	if submit.DomainTag != "" && app.isSharedDomain(submit.DomainTag, height) &&
		agentCapabilities.Has(store.AgentCapabilityDenySharedDomainWrite) &&
		!v23WriteAllowed {
		if app.postAppV23Rules(height) {
			return appV23Denial(authzdenial.CodeSharedWriteRestricted)
		}
		return &abcitypes.ExecTxResult{Code: 11, Log: fmt.Sprintf("access denied: agent %s cannot write shared domain %s", agentID[:16], submit.DomainTag)}
	}
	if submit.DomainTag != "" && !app.isSharedDomain(submit.DomainTag, height) {
		var domainOwner string
		var domainErr error
		explicitWriteRules := app.postAppV18Rules(height) || app.postAppV22Rules(height)
		if app.postAppV23Rules(height) {
			domainOwner, _, domainErr = app.badgerStore.ResolveAppV23OwningAncestor(submit.DomainTag)
		} else if explicitWriteRules {
			domainOwner, _, domainErr = app.badgerStore.ResolveOwningAncestor(submit.DomainTag)
		} else {
			domainOwner, domainErr = app.badgerStore.GetDomainOwner(submit.DomainTag)
		}
		if explicitWriteRules && domainErr != nil {
			return &abcitypes.ExecTxResult{Code: 11, Log: fmt.Sprintf("access denied: invalid domain ownership path: %v", domainErr)}
		}
		if domainErr == nil && domainOwner != "" {
			if domainOwner != authorityID &&
				agentCapabilities.Has(store.AgentCapabilityDenyForeignDomainWrite) &&
				!v23WriteAllowed {
				if app.postAppV23Rules(height) {
					return appV23Denial(authzdenial.CodeForeignWriteRestricted)
				}
				return &abcitypes.ExecTxResult{Code: 11, Log: fmt.Sprintf("access denied: agent %s cannot write domain %s it does not own", agentID[:16], submit.DomainTag)}
			}
			// Domain is owned — check write access (level 2).
			postFork := app.postV8Fork(height)
			recordV8Branch(postFork)
			hasAccess := (explicitWriteRules && domainOwner == authorityID) || v23WriteAllowed
			var accessErr error
			if hasAccess {
				// app-v18: the effective owner inherently controls writes; an
				// explicit self-grant is an optimization, not an authority source.
			} else if explicitWriteRules {
				hasAccess, accessErr = app.badgerStore.HasWriteAccessMultiOrg(submit.DomainTag, authorityID, blockTime, true)
			} else {
				hasAccess, accessErr = app.badgerStore.HasAccessMultiOrgWithFederationPolicy(
					submit.DomainTag, authorityID, 0, blockTime,
					postFork, app.postAppV22Rules(height),
				)
			}
			if accessErr != nil || !hasAccess {
				if app.postAppV23Rules(height) {
					return appV23Denial(authzdenial.CodeMissingWriteGrant)
				}
				return &abcitypes.ExecTxResult{Code: 11, Log: fmt.Sprintf("access denied: agent %s has no write access to domain %s", agentID[:16], submit.DomainTag)}
			}
		} else {
			if agentCapabilities.Has(store.AgentCapabilityDenyDomainClaim) {
				if app.postAppV23Rules(height) {
					return appV23Denial(authzdenial.CodeDomainClaimRestricted)
				}
				return &abcitypes.ExecTxResult{Code: 11, Log: fmt.Sprintf("access denied: agent %s cannot claim unowned domain %s", agentID[:16], submit.DomainTag)}
			}
			// Domain not registered — auto-register with submitting agent as owner.
			// RegisterDomain is check-and-set: it returns ErrDomainAlreadyRegistered on race,
			// in which case we fall through to the access check on the next tx.
			if regErr := app.badgerStore.RegisterDomain(submit.DomainTag, authorityID, "", height); regErr != nil {
				if !errors.Is(regErr, store.ErrDomainAlreadyRegistered) {
					app.logger.Error().Err(regErr).Str("domain", submit.DomainTag).Msg("failed to auto-register domain")
				}
			} else {
				app.logger.Info().Str("domain", submit.DomainTag).Str("owner", agentID[:16]).Msg("auto-registered domain on first memory submit")
				// Mirror the auto-register to the off-chain accessStore so
				// GET /v1/domain/{name} on a mirror-backed deployment, plus
				// any analytics/ops tooling reading Postgres directly, see
				// the domain. Without this, the auto-register path leaves
				// Badger and the mirror diverged from the moment of
				// creation — the inverse of the v7.5.3 read-side fix.
				app.pendingWrites = append(app.pendingWrites, pendingWrite{
					writeType: "domain_register",
					data: &store.DomainEntry{
						DomainName:    submit.DomainTag,
						OwnerAgentID:  authorityID,
						CreatedHeight: height,
						CreatedAt:     blockTime,
					},
				})
				// Also grant the owner full access
				if grantErr := app.badgerStore.SetAccessGrant(submit.DomainTag, authorityID, 2, 0, authorityID); grantErr != nil {
					app.logger.Error().Err(grantErr).Str("domain", submit.DomainTag).Msg("failed to auto-grant owner access")
				} else {
					app.pendingWrites = append(app.pendingWrites, pendingWrite{
						writeType: "access_grant",
						data: &store.AccessGrantEntry{
							Domain:        submit.DomainTag,
							GranteeID:     authorityID,
							GranterID:     authorityID,
							Level:         2,
							CreatedHeight: height,
							CreatedAt:     blockTime,
						},
					})
				}
			}
		}
	}

	// Generate memory ID if not provided.
	memoryID := memoryIDForSubmit(submit, height, agentID)

	// #3 (reverse): a normal memory must not clobber an existing co-commit that owns
	// this id. The processCoCommitSubmit reclaim covers a normal squat being taken
	// over by a co-commit; this covers the opposite (a normal submit landing on an
	// already-co-committed SharedID). Fork-gated on postAppV15Rules so pre-fork
	// blocks replay byte-identical; also closes it on a skip-ahead chain where the
	// v8.4 terminal-status guard below is dormant.
	if app.postAppV15Rules(height) {
		if existingCore, ccErr := app.badgerStore.GetCoCommitCore(memoryID); ccErr == nil && len(existingCore) > 0 {
			return &abcitypes.ExecTxResult{Code: 11, Log: fmt.Sprintf("memory %s is a co-committed id and cannot be overwritten by a normal submit", memoryID)}
		}
	}

	// Store hash on-chain (BadgerDB)
	contentHash := submit.ContentHash
	if len(contentHash) == 0 {
		ch := sha256.Sum256([]byte(submit.Content))
		contentHash = ch[:]
	}

	// app-v25: a client-selected ID becomes an immutable canonical envelope on
	// first acceptance. Historical execution allowed a second agent to reuse a
	// still-proposed ID: Badger retained the first author while the SQL upsert
	// replaced the visible content/author/domain, leaving the serving projection
	// permanently unverifiable. This check deliberately precedes the legacy
	// terminal-status guard: federated deterministic IDs can collide with an
	// already-committed local squat, and classifying every terminal error as a
	// harmless duplicate would permanently bind remote provenance to unrelated
	// local content. Exact replays are no-ops; conflicting or incomplete
	// envelopes are record-locally rejected before either store can be mutated.
	if app.postAppV25Rules(height) {
		existing, disclosureErr := app.memoryDisclosureStateForConsensus(memoryID, height)
		switch {
		case errors.Is(disclosureErr, store.ErrMemoryDisclosureNotFound):
			// First submission for this ID.
		case disclosureErr != nil:
			return &abcitypes.ExecTxResult{Code: 12, Log: fmt.Sprintf(
				"memory %s existing canonical envelope cannot be verified: %v", memoryID, disclosureErr)}
		case !existing.AuthorRecorded || !existing.DomainRecorded || !existing.ClassificationRecorded:
			return &abcitypes.ExecTxResult{Code: 11, Log: fmt.Sprintf(
				"memory %s existing canonical envelope is incomplete; re-submit rejected pending governed repair", memoryID)}
		case existing.Author != agentID ||
			existing.Domain != submit.DomainTag ||
			existing.Classification != uint8(submit.Classification) ||
			!bytes.Equal(existing.ContentHash, contentHash):
			return &abcitypes.ExecTxResult{Code: 11, Log: fmt.Sprintf(
				"memory %s is already bound to a different canonical envelope; re-submit rejected", memoryID)}
		case existing.Status != string(memory.StatusProposed) &&
			existing.Status != string(memory.StatusCommitted) &&
			existing.Status != string(memory.StatusDeprecated):
			return &abcitypes.ExecTxResult{Code: 11, Log: fmt.Sprintf(
				"memory %s has invalid canonical status %q; re-submit rejected", memoryID, existing.Status)}
		default:
			return &abcitypes.ExecTxResult{
				Code: 0,
				Data: []byte(memoryID),
				Log:  fmt.Sprintf("memory %s already submitted (idempotent replay)", memoryID),
			}
		}
	}

	// v8.4: a memoryID that already reached a terminal verdict (committed or
	// deprecated) must not be re-opened. Pre-v8.4, processMemorySubmit reset the
	// on-chain status to proposed unconditionally, so re-submitting an existing
	// ID rewound a committed memory to proposed; a fresh vote then re-reached
	// quorum and the verdict-correctness EWMA / corroboration credit fired AGAIN
	// — a repeatable reputation-gaming vector once v8.3 made those credits matter
	// (poe-drift audit finding). Post-fork the proposed->terminal transition is
	// one-way: reject the re-submit. Re-submitting a still-proposed memory stays
	// allowed (legitimate re-broadcast). Fork-gated so pre-v8.4 blocks replay
	// byte-identical.
	if app.postV8_4Fork(height) {
		if _, st, gErr := app.badgerStore.GetMemoryHash(memoryID); gErr == nil &&
			(st == string(memory.StatusCommitted) || st == string(memory.StatusDeprecated)) {
			return &abcitypes.ExecTxResult{Code: 11, Log: fmt.Sprintf(
				"memory %s already reached terminal status %q; re-submit rejected", memoryID, st)}
		}
	}
	memType := txMemoryTypeToString(submit.MemoryType)

	// Layer-2 content-aware schema gate. Deterministic: pure function of submit
	// bytes + frozen in-binary schemas + read-only Badger lookups. Runs ONLY in
	// FinalizeBlock so the reject is byte-identical on every validator and feeds
	// ComputeAppHash. Enforcement is a pure function of consensus state (the
	// app-v7 fork height) AND a compiled-in registry — no runtime enable flag —
	// so it is replay-safe and cannot be toggled per-node out of band. Placed
	// BEFORE SetMemoryHash so a rejected record never mutates Badger / the AppHash.
	if app.contentValidators != nil && app.contentValidationActive(submit.DomainTag, height) {
		recView := &memory.MemoryRecord{
			MemoryID:        memoryID,
			SubmittingAgent: agentID,
			Content:         submit.Content,
			ContentHash:     contentHash,
			MemoryType:      memory.MemoryType(memType),
			DomainTag:       submit.DomainTag,
			ConfidenceScore: submit.ConfidenceScore,
		}
		outcomeClass := parseOutcomeClass(submit.Content)
		if rejected, reason := app.validateContentInvocation(submit.DomainTag, outcomeClass, recView, credentialID, authorityID, height, blockTime); rejected {
			return &abcitypes.ExecTxResult{
				Code: 18,
				Log:  fmt.Sprintf("content schema rejected for (%s,%s): %s", submit.DomainTag, outcomeClass, reason),
			}
		}
	}

	// app-v20: an active exact-domain scope pins its roster and canonical
	// recoverable envelope in the same Badger transaction as the ordinary memory
	// record. Unscoped domains retain the byte-identical historical path.
	scopedSubmission := false
	if app.postAppV20Fork(height) {
		var scopeErr error
		scopedSubmission, scopeErr = app.setScopedMemorySubmission(submit, memoryID, agentID, contentHash, height, blockTime)
		if scopeErr != nil {
			return &abcitypes.ExecTxResult{Code: 19, Log: "scoped memory submit rejected: " + scopeErr.Error()}
		}
		if scopedSubmission && app.postAppV23Rules(height) {
			if principalErr := app.badgerStore.SetMemoryAuthorPrincipal(memoryID, authorityID); principalErr != nil {
				return appV23ControlDenied()
			}
		}
	}

	if !scopedSubmission {
		if setErr := app.badgerStore.SetMemoryHash(memoryID, contentHash, string(memory.StatusProposed)); setErr != nil {
			return &abcitypes.ExecTxResult{Code: 12, Log: fmt.Sprintf("badger write error: %v", setErr)}
		}
	}

	// v8.4 records the memory's domain on-chain so checkAndApplyQuorum can read it
	// deterministically at verdict time. app-v16+ also requires the record because
	// challenge/forget authorization is domain-based and app-v17 may be activated
	// independently of v8.4. Both gates are strict >, keeping historical blocks and
	// each activation block byte-identical. Shared domains are recorded too — the
	// quorum decides per-vote whether to use domain-conditional weight or the scalar.
	if !scopedSubmission && submit.DomainTag != "" && app.shouldRecordMemoryDomain(height) {
		if domErr := app.badgerStore.SetMemoryDomain(memoryID, submit.DomainTag); domErr != nil {
			if app.postAppV23Rules(height) {
				return appV23ControlDenied()
			}
			app.logger.Error().Err(domErr).Str("memory_id", memoryID).Msg("set memory domain")
		}
	}

	// app-v10: record the memory's author (submitting agent) on-chain so the
	// corroboration guard can reject self-corroboration deterministically — the
	// memory:<id> record stores only contentHash+status, not the author. Written
	// IMMUTABLY (only when unset): a still-proposed memory may be re-submitted
	// (legitimate re-broadcast), and a client-supplied memoryID could be reused by
	// a different agent, so overwriting would let a re-submitter displace the
	// original author and then slip that original author past the self-check.
	// First post-fork writer wins. Post-fork only; the strict-> gate keeps pre-fork
	// blocks + the activation block byte-identical (no memauthor: key enters the
	// AppHash keyspace until H_act+1).
	if !scopedSubmission && app.postAppV10Rules(height) {
		existing, gErr := app.badgerStore.GetMemoryAuthor(memoryID)
		if gErr != nil {
			if app.postAppV23Rules(height) {
				return appV23ControlDenied()
			}
			app.logger.Error().Err(gErr).Str("memory_id", memoryID).Msg("app-v10 read memory author")
		} else if existing == "" {
			if authErr := app.badgerStore.SetMemoryAuthor(memoryID, agentID); authErr != nil {
				if app.postAppV23Rules(height) {
					return appV23ControlDenied()
				}
				app.logger.Error().Err(authErr).Str("memory_id", memoryID).Msg("app-v10 set memory author")
			} else if app.postAppV23Rules(height) {
				if principalErr := app.badgerStore.SetMemoryAuthorPrincipal(memoryID, authorityID); principalErr != nil {
					return appV23ControlDenied()
				}
			}
		}
	}

	if len(appV30Signers) > 0 {
		if _, err := app.applyAppV30Admission(
			appV30LocalChainID,
			memoryID,
			submit.DerivedFrom,
			appV30Signers,
		); err != nil {
			return &abcitypes.ExecTxResult{
				Code: 12,
				Log:  "persist app-v30 lineage and taint admission: " + err.Error(),
			}
		}
	}
	if len(appV30Signers) > 0 {
		if err := app.badgerStore.SetAppV30Provenance(
			memoryID,
			appV30Signers,
		); err != nil {
			return &abcitypes.ExecTxResult{
				Code: 12,
				Log:  "persist app-v30 provenance: " + err.Error(),
			}
		}
	}

	// Buffer PostgreSQL write for Commit — this is the ONLY path that writes
	// memories to the offchain store, enforcing consensus-first ordering.
	record := &memory.MemoryRecord{
		MemoryID:        memoryID,
		SubmittingAgent: agentID,
		Content:         submit.Content,
		ContentHash:     contentHash,
		EmbeddingHash:   submit.EmbeddingHash,
		MemoryType:      memory.MemoryType(memType),
		DomainTag:       submit.DomainTag,
		ConfidenceScore: submit.ConfidenceScore,
		Status:          memory.StatusProposed,
		ParentHash:      submit.ParentHash,
		TaskStatus:      memory.TaskStatus(submit.TaskStatus),
		CreatedAt:       blockTime,
	}

	// Enrich with off-chain supplementary data (embedding vector, provider,
	// knowledge triples) that the REST handler cached before broadcasting.
	// Only the node that received the REST request will have this data.
	var suppTriples []memory.KnowledgeTriple
	if app.SuppCache != nil {
		if supp := app.SuppCache.Pop(memoryID); supp != nil {
			record.Embedding = supp.Embedding
			record.Provider = supp.Provider
			record.Assignee = supp.Assignee
			if record.MemoryType == memory.TypeTask {
				record.Assignee = app.appV23LocalTaskAssignee(record.Assignee, height)
			}
			record.EmbeddingProvider = supp.EmbeddingProvider
			if len(supp.EmbeddingHash) > 0 {
				record.EmbeddingHash = supp.EmbeddingHash
			}
			suppTriples = supp.KnowledgeTriples
		}
	}
	if taskIdempotency != nil {
		// The consensus binding is the durable assignment source. This survives
		// a REST disconnect or process restart even when the supplementary
		// projection cache is empty by FinalizeBlock.
		record.Assignee = taskIdempotency.binding.AssigneeID
	}

	// Memory must be inserted before triples (FK constraint: knowledge_triples.memory_id → memories).
	app.pendingWrites = append(app.pendingWrites, pendingWrite{writeType: "memory", data: record})
	// A keyed app-v23 task binds its canonical tags into the durable payload
	// digest. Project that exact set (including the empty set, which clears any
	// stale local rows for the deterministic memory ID) in the same Commit
	// transaction as the memory and idempotency receipt. Ordinary unscoped
	// records retain their historical post-Commit REST projection; scoped
	// records retain their app-v20 canonical projection.
	if taskIdempotency != nil || (scopedSubmission && len(submit.Tags) > 0) {
		app.pendingWrites = append(app.pendingWrites, pendingWrite{writeType: "memory_tags", data: &memoryTagsData{
			MemoryID: memoryID,
			Tags:     append([]string(nil), submit.Tags...),
		}})
	}

	if len(suppTriples) > 0 {
		app.pendingWrites = append(app.pendingWrites, pendingWrite{
			writeType: "triples",
			data:      &triplesData{MemoryID: memoryID, Triples: suppTriples},
		})
	}

	// Store memory classification on-chain. v6.8.6: caller's classification
	// is honored verbatim — a submitted value of 0 means PUBLIC (cross-org
	// readable subject to domain-access checks), not "missing → INTERNAL".
	// Prior versions silently bumped 0→INTERNAL here, which combined with
	// the per-record classification gate in handleQueryMemory to drop every
	// cross-agent read where the reader had no shared org with the writer —
	// even when visible_agents="*" had been granted. Wire-format backward
	// compat for old txs that omit the classification byte still defaults
	// to INTERNAL in tx/codec.go decodeMemorySubmit.
	classification := uint8(submit.Classification)
	if !scopedSubmission {
		if classErr := app.badgerStore.SetMemoryClassification(memoryID, classification); classErr != nil {
			if app.postAppV23Rules(height) {
				return appV23ControlDenied()
			}
			app.logger.Error().Err(classErr).Str("memory_id", memoryID).Msg("failed to set memory classification")
		}
	}
	if app.postAppV25Rules(height) {
		if heightErr := app.badgerStore.SetMemorySubmissionHeight(
			memoryID, height,
		); heightErr != nil {
			return &abcitypes.ExecTxResult{
				Code: 12,
				Log:  "persist app-v25 memory submission cutoff: " + heightErr.Error(),
			}
		}
	}
	if taskIdempotency != nil {
		// Persist the receipt only after every fallible semantic validation has
		// passed and the memory's consensus fields have been staged in the same
		// outer Badger transaction. A committed binding can therefore never
		// point at a task transaction that consensus rejected.
		if err := app.badgerStore.SetAppV23TaskIdempotencyBinding(
			authorityID, taskIdempotency.key, taskIdempotency.binding,
		); err != nil {
			if errors.Is(err, store.ErrAppV23TaskIdempotencyConflict) {
				return &abcitypes.ExecTxResult{Code: 17, Log: err.Error()}
			}
			return &abcitypes.ExecTxResult{Code: 17, Log: "persist task idempotency binding: " + err.Error()}
		}
	}

	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "mem_classification",
		data: &memClassificationData{
			MemoryID:       memoryID,
			Classification: store.ClearanceLevel(classification),
		},
	})

	metrics.MemoriesTotal.WithLabelValues(memType, submit.DomainTag, "proposed").Inc()

	return &abcitypes.ExecTxResult{
		Code: 0,
		Data: []byte(memoryID),
		Log:  fmt.Sprintf("memory %s submitted", memoryID),
	}
}

// appV23LocalTaskAssignee sanitizes node-local supplementary projection data.
// Supplementary cache contents are deliberately outside consensus, so this
// function must never change the transaction result or consensus state. Root
// may author an unassigned human CEREBRUM task, but no current or historical
// Root identity may be persisted as an ordinary task assignee.
func (app *SageApp) appV23LocalTaskAssignee(assignee string, height int64) string {
	if assignee == "" || !app.postAppV23Rules(height) {
		return assignee
	}
	root, err := app.badgerStore.GetAppV23Root()
	if err != nil || root == nil {
		return ""
	}
	wasRoot, err := app.badgerStore.IsAppV23RootCredential(assignee)
	if err != nil ||
		wasRoot ||
		assignee == root.PrincipalID ||
		assignee == root.CredentialID {
		return ""
	}
	return assignee
}

// memoryIDForSubmit is shared by normal execution and the app-v20 exact-block
// crash-replay recognizer. Keep this byte-for-byte equivalent to the historical
// derivation: it intentionally hashes the submitted ContentHash field before
// processMemorySubmit's empty-hash fallback.
func memoryIDForSubmit(submit *tx.MemorySubmit, height int64, agentID string) string {
	if submit.MemoryID != "" {
		return submit.MemoryID
	}
	h := sha256.Sum256([]byte(fmt.Sprintf("%x:%d:%s", submit.ContentHash, height, agentID)))
	return hex.EncodeToString(h[:16])
}

// maxCoCommitCoauthors caps the coauthor count on a single co-commit envelope.
// Each coauthor costs one ed25519.Verify on the FinalizeBlock consensus hot path,
// so an uncapped count is an asymmetric liveness-DoS (CheckTx does O(1) work).
// 64 is generous for real collaboration (family/dept/org circles); org-scale
// N-party fan-out is the deferred star/Merkle anchoring design, not one envelope.
const maxCoCommitCoauthors = 64

// A reclaimed normal-memory squat may have accumulated arbitrarily many stale
// vote keys. Above app-v20 the complete block shares one bounded Badger
// transaction, so opportunistic hygiene must not let one co-commit consume the
// transaction budget. The terminal-status guard already prevents leftover
// votes from changing the committed co-commit; later maintenance can remove
// them outside this consensus transition.
const maxAppV20CoCommitStaleVotePrune = 64

// Domain reassignment must invalidate every old grant. Truncation would be a
// security bug, so app-v20 preflights and rejects an oversized grant set before
// changing ownership; operators can revoke/drain it over earlier blocks.
const maxAppV20DomainReassignGrantPurge = 256

// maxRemoteChainIDLen mirrors CometBFT's MaxChainIDLen — a cross_fed remote_chain_id
// can never be longer than a real genesis ChainID.
const maxRemoteChainIDLen = 50

// isAllZeroBytes reports whether every byte is zero — used to reject an all-zero
// ed25519 pubkey (a small-order point that can pass Verify for crafted messages),
// mirroring the guard in VerifyAgentProof.
func isAllZeroBytes(b []byte) bool {
	for _, x := range b {
		if x != 0 {
			return false
		}
	}
	return true
}

// processCoCommitSubmit commits a jointly-signed co-commit envelope (tx 31) as a
// NATIVE local memory on THIS chain, keyed by the content-derived, height-free
// SharedID and cross-anchorable by peers. It clones processMemorySubmit's write
// discipline with two differences: (1) the LOCAL submitter passes local authz,
// while every FOREIGN coauthor is verified by STANDALONE ed25519 signature only
// (never through HasAccessMultiOrg/ListAgentOrgs — a foreign pubkey has no local
// org membership and would correctly fail); (2) the id is the SharedID, not a
// height-derived id, so both chains agree on it before either commits.
// Dual-gated on postAppV15Fork; every reject returns BEFORE any state write.
func (app *SageApp) processCoCommitSubmit(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	// GATE 2 (exec reject): before ANY payload deref / state read / nonce effect.
	postV15 := app.postAppV15Fork(height)
	recordAppV15Branch(postV15)
	if !postV15 {
		return &abcitypes.ExecTxResult{Code: 10, Log: "unknown tx type"}
	}

	env := parsedTx.CoCommitSubmit
	if env == nil {
		return &abcitypes.ExecTxResult{Code: 93, Log: "missing CoCommitSubmit payload"}
	}
	if app.postAppV23Rules(height) {
		if err := store.ValidateAppV23DomainName(env.Domain); err != nil {
			return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit: invalid domain: " + err.Error()}
		}
	}

	// app-v16: a co-committed memory MUST carry a domain, same as processMemorySubmit.
	// Otherwise it lands as a domainless committed record (SetMemoryHash below writes
	// no memdomain: when env.Domain=="") that can never be deprecated — recreating the
	// legacy state this fork remediates. Reject BEFORE any write. Fork-gated
	// (postAppV16Rules, strict >) so pre-fork blocks replay byte-identically.
	if app.postAppV16Rules(height) && env.Domain == "" {
		return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit rejected: a non-empty domain is required (app-v16)"}
	}

	// LOCAL submitter identity (the node broadcasting to its own chain).
	localCredentialID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 94, Log: fmt.Sprintf("co-commit: agent identity verification failed: %v", err)}
	}
	localCapabilities, capabilityErr := app.agentCapabilitiesAt(localCredentialID, height)
	if capabilityErr != nil {
		return &abcitypes.ExecTxResult{Code: 97, Log: "co-commit: access denied: " + capabilityErr.Error()}
	}
	v23WriteAllowed := false
	if app.postAppV23Rules(height) {
		_, enrollment, _, actorErr := app.appV23Actor(localCredentialID)
		if errors.Is(actorErr, store.ErrAppV23NeedsApproval) {
			return appV23Denial(authzdenial.CodePrincipalPendingReview)
		}
		if actorErr != nil || enrollment == nil || uint8(env.Classification) > enrollment.Clearance {
			return appV23ControlDenied()
		}
		if readinessErr := app.requireAppV24ForDirectGenesisCompanion(enrollment, height); readinessErr != nil {
			return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit rejected: " + readinessErr.Error()}
		}
		allowed, denialCode, decisionErr := app.appV23DomainDecision(
			parsedTx, localCredentialID, env.Domain, store.AppV23VerbWrite, height, blockTime,
		)
		if decisionErr != nil {
			return appV23ControlDenied()
		}
		if denialCode != "" {
			return appV23Denial(denialCode)
		}
		v23WriteAllowed = allowed
	}

	if len(env.Coauthors) == 0 {
		return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit: envelope has no coauthors"}
	}
	if len(env.ContentHash) == 0 {
		return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit: envelope has no content hash"}
	}
	// #5: cap coauthor count BEFORE the per-coauthor verify loop (one ed25519.Verify
	// each on the FinalizeBlock hot path; CheckTx does O(1) — an uncapped count is an
	// asymmetric liveness DoS). Independent of the codec's allocation bound.
	if len(env.Coauthors) > maxCoCommitCoauthors {
		return &abcitypes.ExecTxResult{Code: 95, Log: fmt.Sprintf("co-commit: too many coauthors (%d > %d)", len(env.Coauthors), maxCoCommitCoauthors)}
	}
	// #4: a co-commit is inherently multi-party — require >=2 DISTINCT coauthor
	// pubkeys and reject in-envelope duplicates. Without this, a single self-coauthor
	// envelope degenerates into a voter-skipping single-node direct-commit (P1 alone
	// permits len==1). Combined with P1 (submitter is a coauthor), >=2 distinct
	// guarantees >=1 genuine foreign party. Membership-only map use (no iteration) —
	// deterministic.
	seenPub := make(map[string]struct{}, len(env.Coauthors))
	for _, c := range env.Coauthors {
		k := string(c.PubKey)
		if _, dup := seenPub[k]; dup {
			return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit: duplicate coauthor pubkey"}
		}
		seenPub[k] = struct{}{}
	}
	if len(seenPub) < 2 {
		return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit: requires at least 2 distinct coauthors"}
	}
	// P2: only schema version 1 exists in the v11.0 MVP. Reject unknown versions now
	// — before any version-gated interpretation ships — rather than persisting an
	// uninterpretable envelope into the AppHash.
	if env.SchemaVersion != 1 {
		return &abcitypes.ExecTxResult{Code: 95, Log: fmt.Sprintf("co-commit: unsupported schema version %d", env.SchemaVersion)}
	}

	// Verify EVERY coauthor's standalone ed25519 signature over CanonicalCoreBytes.
	// No registration lookup — foreign coauthor authority was established once on
	// their home chain and is proven here by signature alone (self-attesting).
	core := tx.CanonicalCoreBytes(env)
	var appV23Root *store.AppV23RootState
	if app.postAppV23Rules(height) {
		appV23Root, err = app.badgerStore.GetAppV23Root()
		if err != nil || appV23Root == nil {
			return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit: app-v23 root state unavailable"}
		}
	}
	for _, c := range env.Coauthors {
		if len(c.PubKey) != ed25519.PublicKeySize || len(c.Sig) != ed25519.SignatureSize || isAllZeroBytes(c.PubKey) {
			return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit: malformed coauthor proof"}
		}
		if !auth.Verify(ed25519.PublicKey(c.PubKey), core, c.Sig) {
			return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit: coauthor signature invalid"}
		}
		if appV23Root != nil {
			coauthorID := hex.EncodeToString(c.PubKey)
			wasRoot, markerErr := app.badgerStore.IsAppV23RootCredential(coauthorID)
			if markerErr != nil {
				return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit: app-v23 root credential history unavailable"}
			}
			if wasRoot && coauthorID != appV23Root.CredentialID {
				return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit: retired Root credential cannot coauthor"}
			}
		}
	}

	// P1: the LOCAL submitter must itself be one of the coauthors — you commit what
	// you co-signed. Binds the relay to a participant so a non-party cannot replay a
	// jointly-signed envelope onto an unrelated chain. (localID = hex(AgentPubKey);
	// the full cross-network freshness/federation-status bind is deferred footgun E.)
	localIsCoauthor := false
	for _, c := range env.Coauthors {
		if hex.EncodeToString(c.PubKey) == localCredentialID {
			localIsCoauthor = true
			break
		}
	}
	if !localIsCoauthor {
		return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit: submitter is not one of the coauthors"}
	}
	localAuthorityID, err := app.appV23PrincipalIDForCredential(localCredentialID, height)
	if err != nil {
		return appV23ControlDenied()
	}
	// Preserve the exact local coauthor/signing credential as provenance. The
	// immutable Root principal remains the authority identity for ownership and
	// grants across credential handover.
	localID := localCredentialID

	// Bind the id to the SIGNED core: recompute the content-derived SharedID and
	// require it to match the envelope's claim (rejects a spoofed/renamed id).
	coreHash := tx.CoreHashOf(env)
	if env.SharedID != tx.ComputeSharedID(coreHash, env.Coauthors, env.AgreementNonce) {
		return &abcitypes.ExecTxResult{Code: 96, Log: "co-commit: SharedID does not match signed core"}
	}
	sharedID := env.SharedID
	var appV30Signers []store.AppV30ProvenanceSigner
	var appV30LocalChainID string
	if app.postAppV30Fork(height) {
		var provenanceErr error
		appV30Signers, provenanceErr = appV30CoCommitProvenanceSigners(
			appV23Root,
			env,
		)
		if provenanceErr != nil {
			return &abcitypes.ExecTxResult{Code: 99, Log: "co-commit: " + provenanceErr.Error()}
		}
		if provenanceErr = app.badgerStore.ValidateAppV30Provenance(
			sharedID,
			appV30Signers,
		); provenanceErr != nil {
			return &abcitypes.ExecTxResult{Code: 98, Log: "co-commit: provenance conflict: " + provenanceErr.Error()}
		}
		appV30LocalChainID = app.expectedConsensusChainIDValue()
		if _, provenanceErr = app.badgerStore.ValidateTaintAdmission(
			appV30LocalChainID,
			sharedID,
			nil,
			appV30Signers,
		); provenanceErr != nil {
			return &abcitypes.ExecTxResult{
				Code: 99,
				Log:  "co-commit: taint admission preflight failed: " + provenanceErr.Error(),
			}
		}
	}

	// Footgun E — freshness + federation-status bind (both determinism-safe: only
	// the block's own deterministic blockTime and on-chain cross_fed state, never
	// time.Now). (1) Enforce the jointly-signed validity window; NotBefore/NotAfter
	// live in CanonicalCoreBytes so every coauthor committed to them. (2) Reject if
	// ANY coauthor's home chain has a cross_fed record that is not "active"
	// (revoked). Together these stop a stale counter-signed envelope from being
	// resurrected after a federation is rotated (window lapses) or revoked (status).
	// Note: a coauthor whose chain has NO cross_fed record here — including the LOCAL
	// coauthor, since a chain never self-federates — is not rejected; the app has no
	// deterministic self-chain_id to require a positive "active", so this gate is the
	// determinism-safe "reject if explicitly revoked", not "require active".
	bt := blockTime.Unix()
	if env.NotBefore != 0 && bt < env.NotBefore {
		return &abcitypes.ExecTxResult{Code: 98, Log: "co-commit: envelope not yet valid (NotBefore)"}
	}
	if env.NotAfter != 0 && bt >= env.NotAfter {
		return &abcitypes.ExecTxResult{Code: 98, Log: "co-commit: envelope validity window expired (NotAfter)"}
	}
	for _, c := range env.Coauthors {
		if _, _, _, _, _, _, status, gErr := app.badgerStore.GetCrossFed(c.ChainID); gErr == nil && status != "active" {
			return &abcitypes.ExecTxResult{Code: 98, Log: fmt.Sprintf("co-commit: coauthor chain %s federation not active (%s)", c.ChainID, status)}
		}
	}

	// LOCAL authz for the LOCAL submitter only, on the envelope's domain (foreign
	// coauthors are NOT run through this). Mirror processMemorySubmit's owned-domain
	// write gate; auto-register an unowned, non-shared domain to the local submitter.
	if env.Domain != "" && app.isSharedDomain(env.Domain, height) &&
		localCapabilities.Has(store.AgentCapabilityDenySharedDomainWrite) &&
		!v23WriteAllowed {
		return &abcitypes.ExecTxResult{Code: 97, Log: fmt.Sprintf("co-commit: agent %s cannot write shared domain %s", localID[:16], env.Domain)}
	}
	if env.Domain != "" && !app.isSharedDomain(env.Domain, height) {
		var domainOwner string
		var domainErr error
		explicitWriteRules := app.postAppV18Rules(height) || app.postAppV22Rules(height)
		if app.postAppV23Rules(height) {
			domainOwner, _, domainErr = app.badgerStore.ResolveAppV23OwningAncestor(env.Domain)
		} else if explicitWriteRules {
			domainOwner, _, domainErr = app.badgerStore.ResolveOwningAncestor(env.Domain)
		} else {
			domainOwner, domainErr = app.badgerStore.GetDomainOwner(env.Domain)
		}
		if explicitWriteRules && domainErr != nil {
			return &abcitypes.ExecTxResult{Code: 97, Log: fmt.Sprintf("co-commit: invalid domain ownership path: %v", domainErr)}
		}
		if domainErr == nil && domainOwner != "" {
			if domainOwner != localAuthorityID &&
				localCapabilities.Has(store.AgentCapabilityDenyForeignDomainWrite) &&
				!v23WriteAllowed {
				return &abcitypes.ExecTxResult{Code: 97, Log: fmt.Sprintf("co-commit: agent %s cannot write domain %s it does not own", localID[:16], env.Domain)}
			}
			hasAccess := (explicitWriteRules && domainOwner == localAuthorityID) || v23WriteAllowed
			var accessErr error
			if hasAccess {
				// See processMemorySubmit: ownership itself is sufficient authority.
			} else if explicitWriteRules {
				hasAccess, accessErr = app.badgerStore.HasWriteAccessMultiOrg(env.Domain, localAuthorityID, blockTime, true)
			} else {
				hasAccess, accessErr = app.badgerStore.HasAccessMultiOrgWithFederationPolicy(
					env.Domain, localAuthorityID, 0, blockTime,
					app.postAppV8Rules(height), app.postAppV22Rules(height),
				)
			}
			if accessErr != nil || !hasAccess {
				return &abcitypes.ExecTxResult{Code: 97, Log: fmt.Sprintf("co-commit: agent %s has no write access to domain %s", localID[:16], env.Domain)}
			}
		} else {
			if localCapabilities.Has(store.AgentCapabilityDenyDomainClaim) {
				return &abcitypes.ExecTxResult{Code: 97, Log: fmt.Sprintf("co-commit: agent %s cannot claim unowned domain %s", localID[:16], env.Domain)}
			}
			// Domain not registered — auto-register with the local submitter as owner.
			// M1: mirror processMemorySubmit — ALSO create the owner's level-2
			// self-grant and mirror both writes off-chain, or an org-less owner is
			// locked out of their own domain on every subsequent write (HasAccessMultiOrg
			// has no owner shortcut).
			if regErr := app.badgerStore.RegisterDomain(env.Domain, localAuthorityID, "", height); regErr != nil {
				if !errors.Is(regErr, store.ErrDomainAlreadyRegistered) {
					app.logger.Error().Err(regErr).Str("domain", env.Domain).Msg("co-commit: auto-register domain")
				}
			} else {
				app.pendingWrites = append(app.pendingWrites, pendingWrite{
					writeType: "domain_register",
					data: &store.DomainEntry{
						DomainName:    env.Domain,
						OwnerAgentID:  localAuthorityID,
						CreatedHeight: height,
						CreatedAt:     blockTime,
					},
				})
				if grantErr := app.badgerStore.SetAccessGrant(env.Domain, localAuthorityID, 2, 0, localAuthorityID); grantErr != nil {
					app.logger.Error().Err(grantErr).Str("domain", env.Domain).Msg("co-commit: auto-grant owner access")
				} else {
					app.pendingWrites = append(app.pendingWrites, pendingWrite{
						writeType: "access_grant",
						data: &store.AccessGrantEntry{
							Domain:        env.Domain,
							GranteeID:     localAuthorityID,
							GranterID:     localAuthorityID,
							Level:         2,
							CreatedHeight: height,
							CreatedAt:     blockTime,
						},
					})
				}
			}
		}
	}

	// app-v20: co-commit has its own immediate-commit authority model and cannot
	// safely inherit a scope ballot without a new jointly-signed envelope schema.
	// Refuse it for an active/paused scoped domain so it cannot bypass the pinned
	// scoped quorum path. Retired scopes release their mapping and resume the
	// ordinary unscoped lifecycle by design.
	if err := app.rejectScopedCoCommit(env.Domain, height); err != nil {
		return &abcitypes.ExecTxResult{Code: 97, Log: "co-commit: " + err.Error()}
	}

	// #3 namespace-collision defense + resubmit guard. SharedID is content-derived,
	// height-free, and published in the CommitReceipt, so it is publicly predictable
	// — an attacker can front-run a NORMAL memory into memory:<sharedID> to try to
	// block or hijack the co-commit. Distinguish the two cases by cocommit:core:
	//   - cocommit:core:<sharedID> present ⇒ THIS chain already co-committed this
	//     SharedID ⇒ reject the (idempotent) re-submit.
	//   - absent but memory:<sharedID> present ⇒ a front-run SQUAT. The co-commit is
	//     the cryptographic owner of this id (sha256 preimage resistance means no
	//     attacker can target an arbitrary existing id, only this predictable one),
	//     so it RECLAIMS the slot below — overwriting the squat's content + author.
	//     This defeats both the denial and the hijack variants of the collision.
	if existingCore, ccErr := app.badgerStore.GetCoCommitCore(sharedID); ccErr == nil && len(existingCore) > 0 {
		return &abcitypes.ExecTxResult{Code: 98, Log: fmt.Sprintf("co-commit %s already committed on this chain", sharedID)}
	}

	// app-v28: the tombstone rule, enforced by consensus instead of only at the
	// local REST submission boundary. A co-commit never consults the voter — block
	// inclusion is decisive — so the content-hash dedup that keeps a rejected
	// memory's exact bytes out of the store does not run on this path, and a
	// directly broadcast envelope never meets the REST guard at all. The reverse
	// index makes the predicate a bounded lookup: does any memory OTHER than this
	// SharedID carry these exact bytes and a status that is no longer proposed?
	// (The exclusion is the same one the REST guard applies, so an idempotent
	// re-send or a squat-reclaim of this id is still decided by its own record.)
	//
	// Strict H+1 boundary: the activation block keeps app-v27 semantics, and the
	// index it promotes describes H-1 state. A store error refuses rather than
	// allowing: this is a consensus rule, and "the index is unreadable" is a node
	// fault, not a reason to admit bytes the chain agreed never to re-admit.
	if app.postAppV28Rules(height) {
		tombstoned, tombErr := app.badgerStore.CoCommitTombstoned(env.ContentHash, sharedID)
		if tombErr != nil {
			return &abcitypes.ExecTxResult{Code: 99, Log: fmt.Sprintf("co-commit: tombstone lookup failed: %v", tombErr)}
		}
		if tombstoned {
			return &abcitypes.ExecTxResult{Code: 97, Log: "co-commit: content hash matches a different memory that has already left proposed (deprecated, challenged or committed) — reinstate the original memory, or change the content"}
		}
	}

	// app-v17 (C5): squat-reclaim stale-vote hygiene. The cocommit:core guard above
	// proved this SharedID was NOT previously co-committed, so a pre-existing
	// memory:<sharedID> is a front-run squat that the reclaim below overwrites to
	// committed. If that squat was submitted as a normal proposed memory it may have
	// accrued vote:<sharedID>:* keys, which survive as orphaned consensus state
	// forever (no consensus-path cleanup exists). Clear them here. Above app-v20,
	// clear only a deterministic prefix so cleanup cannot exhaust the block-wide
	// Badger transaction; remaining keys are inert under the terminal-status
	// guard. This is
	// defense-in-depth behind the app-v15 priorStatus==proposed terminal-write guard
	// in checkAndApplyQuorum, which already stops a stale vote from re-flipping the
	// reclaimed (now committed) memory. Deterministic: PrefixKeys returns the keys
	// lexicographically sorted and deletion order is AppHash-neutral. Gated
	// postAppV17Rules (strict >), so a reclaim on a pre-fork/never-activated chain
	// leaves every vote key exactly as today ⇒ byte-identical replay.
	if app.postAppV17Rules(height) {
		if _, _, mhErr := app.badgerStore.GetMemoryHash(sharedID); mhErr == nil {
			votePruneLimit := 0
			if app.postAppV20Fork(height) {
				votePruneLimit = maxAppV20CoCommitStaleVotePrune
			}
			voteKeys, vkErr := app.badgerStore.PrefixKeysLimit("vote:"+sharedID+":", votePruneLimit)
			if vkErr != nil {
				return &abcitypes.ExecTxResult{Code: 99, Log: fmt.Sprintf("co-commit: stale-vote scan error: %v", vkErr)}
			}
			for _, vk := range voteKeys {
				if delErr := app.badgerStore.DeleteState(vk); delErr != nil {
					return &abcitypes.ExecTxResult{Code: 99, Log: fmt.Sprintf("co-commit: stale-vote clear error: %v", delErr)}
				}
			}
		}
	}

	// Write the native local memory keyed by SharedID, COMMITTED immediately. A
	// co-commit is already ratified by every coauthor's signature (verified above),
	// and its inclusion in this block IS BFT consensus — the same "block inclusion
	// is decisive" logic as processMemoryChallenge. It must NOT go through the local
	// content-quality quorum voter: the envelope carries only ContentHash (no raw
	// content), so the voter's qualityCheck would REJECT it (content < 20 chars) and
	// deprecate it one block later — the feature would never commit. Deterministic
	// across replicas; the voter's GetPendingByDomain returns proposed only, so a
	// committed co-commit is never picked up.
	if setErr := app.badgerStore.SetMemoryHash(sharedID, env.ContentHash, string(memory.StatusCommitted)); setErr != nil {
		return &abcitypes.ExecTxResult{Code: 99, Log: fmt.Sprintf("co-commit: badger write error: %v", setErr)}
	}
	if env.Domain != "" {
		if domErr := app.badgerStore.SetMemoryDomain(sharedID, env.Domain); domErr != nil {
			if app.postAppV23Rules(height) {
				return &abcitypes.ExecTxResult{Code: 99, Log: "co-commit: memory domain write failed"}
			}
			app.logger.Error().Err(domErr).Str("memory_id", sharedID).Msg("co-commit: set memory domain")
		}
	}
	// memauthor = LOCAL submitter; foreign coauthors are recorded in
	// cocommit:coauthors, not memauthor. Written UNCONDITIONALLY (not first-writer-
	// wins): a genuine co-commit re-submit is already rejected above, so the only
	// paths here are a fresh co-commit or a squat-reclaim (#3) — in the reclaim case
	// the author MUST be overwritten to localID to correct the squatter's record.
	if authErr := app.badgerStore.SetMemoryAuthor(sharedID, localID); authErr != nil {
		if app.postAppV23Rules(height) {
			return &abcitypes.ExecTxResult{Code: 99, Log: "co-commit: exact author provenance write failed"}
		}
		app.logger.Error().Err(authErr).Str("memory_id", sharedID).Msg("co-commit: set memory author")
	} else if app.postAppV23Rules(height) {
		if principalErr := app.badgerStore.SetMemoryAuthorPrincipal(sharedID, localAuthorityID); principalErr != nil {
			return &abcitypes.ExecTxResult{Code: 99, Log: "co-commit: author principal write failed"}
		}
	}
	classification := uint8(env.Classification)
	if classErr := app.badgerStore.SetMemoryClassification(sharedID, classification); classErr != nil {
		if app.postAppV23Rules(height) {
			return &abcitypes.ExecTxResult{Code: 99, Log: "co-commit: memory classification write failed"}
		}
		app.logger.Error().Err(classErr).Str("memory_id", sharedID).Msg("co-commit: set memory classification")
	}
	if app.postAppV25Rules(height) {
		if heightErr := app.badgerStore.SetMemorySubmissionHeight(
			sharedID, height,
		); heightErr != nil {
			return &abcitypes.ExecTxResult{
				Code: 99,
				Log:  "co-commit: persist app-v25 submission cutoff: " + heightErr.Error(),
			}
		}
	}

	// Write the co-commit cross-anchor keys (pure functions of tx bytes -> AppHash).
	if wErr := app.badgerStore.SetCoCommitShared(sharedID, env.SchemaVersion); wErr != nil {
		return &abcitypes.ExecTxResult{Code: 99, Log: fmt.Sprintf("co-commit: badger write error: %v", wErr)}
	}
	if wErr := app.badgerStore.SetCoCommitCore(sharedID, coreHash); wErr != nil {
		return &abcitypes.ExecTxResult{Code: 99, Log: fmt.Sprintf("co-commit: badger write error: %v", wErr)}
	}
	if wErr := app.badgerStore.SetCoCommitCoauthors(sharedID, tx.EncodeCoauthorsCanonical(env.Coauthors)); wErr != nil {
		return &abcitypes.ExecTxResult{Code: 99, Log: fmt.Sprintf("co-commit: badger write error: %v", wErr)}
	}
	if app.postAppV23Rules(height) {
		root, rootErr := app.badgerStore.GetAppV23Root()
		if rootErr != nil || root == nil {
			return &abcitypes.ExecTxResult{Code: 99, Log: "co-commit: app-v23 root state unavailable"}
		}
		principalSet := make(map[string]struct{}, len(env.Coauthors))
		for _, coauthor := range env.Coauthors {
			coauthorID := hex.EncodeToString(coauthor.PubKey)
			if coauthorID == root.CredentialID || coauthorID == root.PrincipalID {
				coauthorID = root.PrincipalID
			}
			principalSet[coauthorID] = struct{}{}
		}
		principals := make([]string, 0, len(principalSet))
		for principalID := range principalSet {
			principals = append(principals, principalID)
		}
		sort.Strings(principals)
		if wErr := app.badgerStore.SetCoCommitPrincipals(sharedID, principals); wErr != nil {
			return &abcitypes.ExecTxResult{Code: 99, Log: fmt.Sprintf("co-commit: badger write error: %v", wErr)}
		}
	}
	if len(appV30Signers) > 0 {
		if err := app.badgerStore.SetAppV30Provenance(
			sharedID,
			appV30Signers,
		); err != nil {
			return &abcitypes.ExecTxResult{
				Code: 99,
				Log:  "co-commit: persist app-v30 provenance: " + err.Error(),
			}
		}
		if _, err := app.badgerStore.ApplyTaintAdmission(
			appV30LocalChainID,
			sharedID,
			nil,
			appV30Signers,
		); err != nil {
			return &abcitypes.ExecTxResult{
				Code: 99,
				Log:  "co-commit: apply taint admission: " + err.Error(),
			}
		}
	}

	// Buffer the off-chain memory + classification writes (consensus-first; flush
	// in Commit). Content is not in the envelope (only its hash); the REST layer
	// supplies embedding/provider via SuppCache where available.
	record := &memory.MemoryRecord{
		MemoryID:        sharedID,
		SubmittingAgent: localID,
		ContentHash:     env.ContentHash,
		MemoryType:      memory.MemoryType(txMemoryTypeToString(env.MemoryType)),
		DomainTag:       env.Domain,
		ConfidenceScore: env.ConfidenceScore,
		Status:          memory.StatusCommitted, // committed at submit (see SetMemoryHash above)
		CreatedAt:       blockTime,
	}
	if app.SuppCache != nil {
		if supp := app.SuppCache.Pop(sharedID); supp != nil {
			record.Embedding = supp.Embedding
			record.Provider = supp.Provider
			record.EmbeddingProvider = supp.EmbeddingProvider
			if len(supp.EmbeddingHash) > 0 {
				record.EmbeddingHash = supp.EmbeddingHash
			}
			// Backfill raw content into the OFF-chain record only ("where
			// available" — same per-node asymmetry as embeddings). The badger/
			// AppHash writes above saw only env.ContentHash and are untouched.
			// Hash-gated so a buggy/malicious local caller can't make the
			// off-chain mirror disagree with the jointly-signed envelope.
			if supp.Content != "" {
				if h := sha256.Sum256([]byte(supp.Content)); bytes.Equal(h[:], env.ContentHash) {
					record.Content = supp.Content
				}
			}
		}
	}
	app.pendingWrites = append(app.pendingWrites, pendingWrite{writeType: "memory", data: record})
	// #1/#2: the memory INSERT does not write committed_at; only UpdateStatus (driven
	// by a status_update pendingWrite) does. The normal quorum path emits one on
	// commit — mirror it here so a co-committed row gets committed_at = blockTime
	// instead of NULL. Also converts a reclaimed squat's off-chain row to committed.
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "status_update",
		data: &statusUpdate{
			MemoryID: sharedID,
			Status:   memory.StatusCommitted,
			At:       blockTime,
		},
	})
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "mem_classification",
		data: &memClassificationData{
			MemoryID:       sharedID,
			Classification: store.ClearanceLevel(classification),
		},
	})

	return &abcitypes.ExecTxResult{
		Code: 0,
		Data: []byte(sharedID),
		Log:  fmt.Sprintf("co-commit %s committed (%d coauthors)", sharedID, len(env.Coauthors)),
	}
}

// processCoCommitAttest records a peer's signed CommitReceipt (tx 32) as a
// cross-anchor for a co-committed memory. Three binds, all fail-closed: (1) the
// receipt is validly signed by PeerPubKey; (2) PeerPubKey is a DECLARED coauthor
// for PeerChainID in the SharedID's recorded coauthor set (so an attacker can't
// sign over the public CoreHash with a throwaway key); (3) the receipt's CoreHash
// matches this chain's recorded shared core. The full cross-network validator-set
// / federation-status verification remains deferred (footgun E). Determinism
// (footgun T): the receipt enters the chain ONLY as verbatim signed bytes;
// CommitTime is opaque DATA, never compared to blockTime or used as a branch.
func (app *SageApp) processCoCommitAttest(parsedTx *tx.ParsedTx, height int64, _ time.Time) *abcitypes.ExecTxResult {
	postV15 := app.postAppV15Fork(height)
	recordAppV15Branch(postV15)
	if !postV15 {
		return &abcitypes.ExecTxResult{Code: 10, Log: "unknown tx type"}
	}

	att := parsedTx.CoCommitAttest
	if att == nil {
		return &abcitypes.ExecTxResult{Code: 93, Log: "missing CoCommitAttest payload"}
	}
	if len(att.PeerPubKey) != ed25519.PublicKeySize || len(att.PeerSig) != ed25519.SignatureSize || isAllZeroBytes(att.PeerPubKey) {
		return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit attest: malformed peer proof"}
	}
	// The peer validator must have signed the verbatim receipt bytes.
	if !auth.Verify(ed25519.PublicKey(att.PeerPubKey), att.Receipt, att.PeerSig) {
		return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit attest: peer signature invalid"}
	}
	// Bind on the SIGNED receipt's fields, not the unsigned convenience copies.
	receipt, decErr := tx.DecodeCommitReceipt(att.Receipt)
	if decErr != nil {
		return &abcitypes.ExecTxResult{Code: 96, Log: fmt.Sprintf("co-commit attest: bad receipt: %v", decErr)}
	}
	if receipt.SharedID != att.SharedID || receipt.ChainID != att.PeerChainID {
		return &abcitypes.ExecTxResult{Code: 96, Log: "co-commit attest: receipt SharedID/ChainID mismatch"}
	}
	// Fail-closed CoreHash bind: this chain must hold the same shared core.
	localCore, coreErr := app.badgerStore.GetCoCommitCore(att.SharedID)
	if coreErr != nil {
		return &abcitypes.ExecTxResult{Code: 99, Log: fmt.Sprintf("co-commit attest: badger read error: %v", coreErr)}
	}
	if len(localCore) == 0 {
		return &abcitypes.ExecTxResult{Code: 97, Log: fmt.Sprintf("co-commit attest: no local co-commit for SharedID %s", att.SharedID)}
	}
	if !bytes.Equal(localCore, receipt.CoreHash) {
		return &abcitypes.ExecTxResult{Code: 97, Log: "co-commit attest: receipt CoreHash does not match local core"}
	}
	// H2: bind the attesting peer key to a DECLARED coauthor for that chain. The
	// CoreHash is public on-chain state (a pure function of the tx-31 envelope), so
	// without this bind an attacker could sign a receipt over it with any throwaway
	// key and forge a cross-anchor claiming a peer that never committed. Require
	// (PeerPubKey, PeerChainID) to appear in the SharedID's recorded coauthor set.
	// (The full cross-network validator-set / federation-status bind is deferred
	// footgun E; this is the minimal in-scope peer-identity check.)
	caBlob, caErr := app.badgerStore.GetCoCommitCoauthors(att.SharedID)
	if caErr != nil {
		return &abcitypes.ExecTxResult{Code: 99, Log: fmt.Sprintf("co-commit attest: badger read error: %v", caErr)}
	}
	coauthors, caDecErr := tx.DecodeCoauthorsCanonical(caBlob)
	if caDecErr != nil {
		return &abcitypes.ExecTxResult{Code: 96, Log: fmt.Sprintf("co-commit attest: coauthor decode error: %v", caDecErr)}
	}
	peerIsCoauthor := false
	for _, c := range coauthors {
		if c.ChainID == att.PeerChainID && bytes.Equal(c.PubKey, att.PeerPubKey) {
			peerIsCoauthor = true
			break
		}
	}
	if !peerIsCoauthor {
		return &abcitypes.ExecTxResult{Code: 95, Log: "co-commit attest: peer key is not a recorded coauthor for its chain"}
	}

	// Store sha256(verbatim receipt) as the cross-anchor. Idempotent, late-bindable.
	anchor := sha256.Sum256(att.Receipt)
	if wErr := app.badgerStore.SetCoCommitAnchor(att.SharedID, att.PeerChainID, anchor[:]); wErr != nil {
		return &abcitypes.ExecTxResult{Code: 99, Log: fmt.Sprintf("co-commit attest: badger write error: %v", wErr)}
	}
	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("co-commit %s anchored to peer %s", att.SharedID, att.PeerChainID)}
}

// crossFedAuthorized reports whether senderID may set/revoke Mode-1 exchange
// terms. App-v23 makes peer trust a Root/Admin control-plane action. Before
// app-v23 the historical two tiers remain byte-compatible and reachable by
// solo/org-less nodes: chain-admin, OR owner/ancestor-owner of every concrete
// scoped domain. A wildcard/all-domains agreement always requires chain-admin.
// Pure read-only Badger — deterministic.
func (app *SageApp) crossFedAuthorized(senderID string, allowedDomains []string, height int64) bool {
	if app.postAppV23Rules(height) {
		// Federation trust is a node control-plane mutation after app-v23.
		// Domain ownership must not let a Member/Manager replace a peer key,
		// endpoint, or agreement generation. Current Root signs directly; a
		// current-generation Admin reaches this point only after the central
		// one-action Root elevation proof has been verified and consumed.
		return app.isGlobalAdminAgent(senderID, height)
	}
	if app.isGlobalAdminAgent(senderID, height) {
		return true
	}
	if len(allowedDomains) == 0 {
		return false
	}
	for _, d := range allowedDomains {
		if d == "*" || d == "" {
			return false // all-domains treaty requires chain-admin
		}
		owns, err := app.badgerStore.IsDomainOwnerOrAncestor(d, senderID)
		if err != nil || !owns {
			return false
		}
	}
	return true
}

// processCrossFedSet sets/updates (idempotent upsert) this chain's Mode-1 exchange
// terms for a remote chain (tx 33). Dual-gated on postAppV15Fork. The record is a
// unilateral LOCAL declaration authorized by a local admin — the foreign
// counterparty cannot sign a local approve; mutual trust is established
// off-consensus at the mTLS layer via the pinned PeerPubKey (transport phase).
// Determinism: no time.Now; ExpiresAt is stored as DATA; every reject returns
// before the single Badger write.
func (app *SageApp) processCrossFedSet(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	postV15 := app.postAppV15Fork(height)
	recordAppV15Branch(postV15)
	if !postV15 {
		return &abcitypes.ExecTxResult{Code: 10, Log: "unknown tx type"}
	}
	t := parsedTx.CrossFedTerms
	if t == nil {
		return &abcitypes.ExecTxResult{Code: 100, Log: "missing CrossFedTerms payload"}
	}
	senderID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 101, Log: fmt.Sprintf("cross_fed: agent identity verification failed: %v", err)}
	}
	if t.RemoteChainID == "" || len(t.RemoteChainID) > maxRemoteChainIDLen {
		return &abcitypes.ExecTxResult{Code: 102, Log: "cross_fed: invalid remote_chain_id"}
	}
	if t.Endpoint == "" || len(t.PeerPubKey) == 0 {
		return &abcitypes.ExecTxResult{Code: 103, Log: "cross_fed: missing endpoint or peer key"}
	}
	if t.Status != "active" {
		return &abcitypes.ExecTxResult{Code: 104, Log: "cross_fed: status must be active for a set tx"}
	}
	// These stricter terms validations were introduced with app-v22. Keep the
	// legacy branch byte-for-byte permissive so historical app-v15+ blocks
	// replay to the same AppHash after a binary upgrade.
	if app.postAppV22Rules(height) {
		if uint8(t.MaxClearance) > uint8(tx.ClearanceTopSecret) {
			return &abcitypes.ExecTxResult{Code: 105, Log: "cross_fed: max_clearance must be 0..4"}
		}
		if t.ExpiresAt < 0 || (t.ExpiresAt > 0 && t.ExpiresAt <= blockTime.Unix()) {
			return &abcitypes.ExecTxResult{Code: 105, Log: "cross_fed: expires_at must be zero or in the future"}
		}
		for _, dept := range t.AllowedDepts {
			if dept != "*" {
				return &abcitypes.ExecTxResult{Code: 105, Log: "cross_fed: restrictive allowed_depts is unsupported; omit it or use [\"*\"]"}
			}
		}
	}
	// NOTE: the self-federation guard (remote_chain_id == our own chain_id) is
	// enforced OFF-consensus — at the tx-builder (REST/CLI) and the transport-phase
	// query proxy, where the local chain_id is freely available. It is deliberately
	// NOT a consensus rule: the ABCI app has no reliable, deterministic source for
	// its own chain_id after a restart across ALL deployment modes (amid's
	// standalone ABCI-server mode has no genesis file to read, and persisting
	// req.ChainId would shift the height-1 AppHash), so a handler-side check would
	// risk validators diverging. A self-referential terms record is inert on-chain.
	// AUTHZ over the NEW payload scope: the setter must be entitled to the scope
	// they declare (chain-admin, or owner of every listed domain).
	if !app.crossFedAuthorized(senderID, t.AllowedDomains, height) {
		return &abcitypes.ExecTxResult{Code: 106, Log: fmt.Sprintf("cross_fed: agent %s not authorized to set terms", senderID[:16])}
	}
	// AUTHZ over the EXISTING record on an UPSERT: this is a per-remote-chain
	// singleton keyed only on remote_chain_id, so without this check any principal
	// who owns ANY domain could hijack another party's (or the chain-admin's
	// wildcard) agreement by re-scoping the slot to a throwaway domain they own —
	// substituting attacker PeerPubKey/Endpoint (a confused-deputy that poisons the
	// exact trust anchor the transport phase pins to) and locking the real owner out
	// of revoke. Mirror the revoke path (which authorizes against the STORED scope):
	// modifying an existing record requires authority over its CURRENT scope too.
	if _, _, _, _, existingDomains, _, _, gErr := app.badgerStore.GetCrossFed(t.RemoteChainID); gErr == nil {
		if !app.crossFedAuthorized(senderID, existingDomains, height) {
			return &abcitypes.ExecTxResult{Code: 106, Log: fmt.Sprintf("cross_fed: agent %s not authorized to modify the existing terms for %s", senderID[:16], t.RemoteChainID)}
		}
	}
	if setErr := app.badgerStore.SetCrossFed(t.RemoteChainID, t.Endpoint, t.PeerPubKey,
		uint8(t.MaxClearance), t.ExpiresAt, t.AllowedDomains, t.AllowedDepts, "active"); setErr != nil {
		return &abcitypes.ExecTxResult{Code: 107, Log: fmt.Sprintf("cross_fed: badger write error: %v", setErr)}
	}
	return &abcitypes.ExecTxResult{Code: 0, Data: []byte(t.RemoteChainID), Log: fmt.Sprintf("cross_fed terms set for %s", t.RemoteChainID)}
}

// processCrossFedRevoke tears down an exchange agreement (tx 34). Same authority as
// the set (chain-admin or owner of the agreement's scoped domains). Reason is
// decoded but not persisted (mirror processFederationRevoke).
func (app *SageApp) processCrossFedRevoke(parsedTx *tx.ParsedTx, height int64, _ time.Time) *abcitypes.ExecTxResult {
	postV15 := app.postAppV15Fork(height)
	recordAppV15Branch(postV15)
	if !postV15 {
		return &abcitypes.ExecTxResult{Code: 10, Log: "unknown tx type"}
	}
	r := parsedTx.CrossFedRevoke
	if r == nil {
		return &abcitypes.ExecTxResult{Code: 100, Log: "missing CrossFedRevoke payload"}
	}
	senderID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 101, Log: fmt.Sprintf("cross_fed: agent identity verification failed: %v", err)}
	}
	_, _, _, _, allowedDomains, _, status, gErr := app.badgerStore.GetCrossFed(r.RemoteChainID)
	if gErr != nil {
		return &abcitypes.ExecTxResult{Code: 108, Log: fmt.Sprintf("cross_fed: unknown agreement %s", r.RemoteChainID)}
	}
	if status != "active" {
		return &abcitypes.ExecTxResult{Code: 108, Log: fmt.Sprintf("cross_fed: agreement %s is not active", r.RemoteChainID)}
	}
	if !app.crossFedAuthorized(senderID, allowedDomains, height) {
		return &abcitypes.ExecTxResult{Code: 106, Log: fmt.Sprintf("cross_fed: agent %s not authorized to revoke terms", senderID[:16])}
	}
	if upErr := app.badgerStore.UpdateCrossFedStatus(r.RemoteChainID, "revoked"); upErr != nil {
		return &abcitypes.ExecTxResult{Code: 107, Log: fmt.Sprintf("cross_fed: badger write error: %v", upErr)}
	}
	return &abcitypes.ExecTxResult{Code: 0, Data: []byte(r.RemoteChainID), Log: fmt.Sprintf("cross_fed terms revoked for %s", r.RemoteChainID)}
}

func (app *SageApp) processMemoryVote(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	vote := parsedTx.MemoryVote
	if vote == nil {
		return &abcitypes.ExecTxResult{Code: 13, Log: "missing vote payload"}
	}

	validatorID := auth.PublicKeyToAgentID(parsedTx.PublicKey)
	decision := voteDecisionToString(vote.Decision)

	// Verify voter is in the validator set before recording.
	if _, isValidator := app.validators.GetValidator(validatorID); !isValidator {
		return &abcitypes.ExecTxResult{Code: 13, Log: fmt.Sprintf("vote rejected: %s is not in the validator set", validatorID[:16])}
	}
	if app.postAppV25Rules(height) {
		contentHash, status, err := app.badgerStore.GetMemoryHash(vote.MemoryID)
		if err != nil {
			return &abcitypes.ExecTxResult{
				Code: 13,
				Log:  fmt.Sprintf("vote rejected: unknown canonical memory %s", vote.MemoryID),
			}
		}
		if len(contentHash) != sha256.Size {
			return &abcitypes.ExecTxResult{
				Code: 13,
				Log: fmt.Sprintf(
					"vote rejected: canonical memory %s has no verifiable content hash",
					vote.MemoryID,
				),
			}
		}
		if status != string(memory.StatusProposed) {
			return &abcitypes.ExecTxResult{
				Code: 13,
				Log: fmt.Sprintf(
					"vote rejected: canonical memory %s is %s, not proposed",
					vote.MemoryID, status,
				),
			}
		}
		existingVote, voteErr := app.badgerStore.GetState(
			fmt.Sprintf("vote:%s:%s", vote.MemoryID, validatorID),
		)
		if voteErr != nil {
			return &abcitypes.ExecTxResult{
				Code: 13,
				Log:  fmt.Sprintf("vote rejected: canonical vote lookup failed: %v", voteErr),
			}
		}
		if len(existingVote) > 0 {
			return &abcitypes.ExecTxResult{
				Code: 13,
				Log: fmt.Sprintf(
					"vote rejected: validator %s already voted on canonical memory %s",
					validatorID[:16], vote.MemoryID,
				),
			}
		}
	}

	// app-v20: if this memory has a pinned scope ballot, only a member of that
	// exact historical ballot may vote. Roster updates are prospective and a
	// live-scope lookup must never rewrite an in-flight denominator.
	var scopedBallot *scope.Ballot
	if app.postAppV20Fork(height) {
		var ballotErr error
		scopedBallot, ballotErr = app.badgerStore.GetScopeBallot(vote.MemoryID)
		if ballotErr != nil {
			return &abcitypes.ExecTxResult{Code: 13, Log: "vote rejected: scope ballot lookup failed: " + ballotErr.Error()}
		}
		if scopedBallot != nil && !scopeBallotHasMember(*scopedBallot, validatorID) {
			return &abcitypes.ExecTxResult{Code: 13, Log: fmt.Sprintf("vote rejected: %s is not a pinned member of scope ballot %s", validatorID[:16], scopedBallot.ScopeID)}
		}
		if scopedBallot == nil {
			if domain, domainErr := app.badgerStore.GetMemoryDomain(vote.MemoryID); domainErr == nil && len(domain) > maxAppV20IdentifierBytes {
				return &abcitypes.ExecTxResult{Code: appV20ResourceLimitCode, Log: fmt.Sprintf("vote rejected: legacy memory domain has %d bytes, app-v20 limit %d", len(domain), maxAppV20IdentifierBytes)}
			}
		}
	}

	app.logger.Info().
		Str("memory_id", vote.MemoryID).
		Str("validator_id", validatorID[:16]).
		Str("decision", decision).
		Msg("processing vote")

	// Store vote on-chain
	newVote := true
	if scopedBallot != nil {
		var voteErr error
		newVote, voteErr = app.badgerStore.SetScopedVote(vote.MemoryID, validatorID, decision, height)
		if voteErr != nil {
			return &abcitypes.ExecTxResult{Code: 14, Log: fmt.Sprintf("scoped vote rejected: %v", voteErr)}
		}
	} else {
		voteKey := fmt.Sprintf("vote:%s:%s", vote.MemoryID, validatorID)
		if err := app.badgerStore.SetState(voteKey, []byte(decision)); err != nil {
			return &abcitypes.ExecTxResult{Code: 14, Log: fmt.Sprintf("badger write error: %v", err)}
		}
	}
	if app.postAppV25Rules(height) && newVote {
		previouslyCredited, err := app.badgerStore.ConsumeMemoryLegacyRevoteCredit(
			vote.MemoryID, validatorID,
		)
		if err != nil {
			return &abcitypes.ExecTxResult{
				Code: 14,
				Log:  fmt.Sprintf("legacy vote credit lookup failed: %v", err),
			}
		}
		if previouslyCredited {
			// The historical ballot already incremented validator PoE stats.
			// Keep the recast ballot for the repaired envelope's fresh quorum,
			// but never reward the same validator twice.
			newVote = false
		}
	}

	// Increment on-chain validator vote stats for PoE scoring
	if newVote {
		accepted := decision == "accept"
		uHeight := uint64(height) // #nosec G115 -- height is always non-negative
		if err := app.badgerStore.IncrementVoteStats(validatorID, accepted, uHeight, app.postV8_3Fork(height)); err != nil {
			app.logger.Error().Err(err).Str("validator", validatorID).Msg("failed to increment vote stats")
		}
	}

	// Buffer PostgreSQL vote write
	voteRecord := &store.ValidationVote{
		MemoryID:    vote.MemoryID,
		ValidatorID: validatorID,
		Decision:    decision,
		Rationale:   vote.Rationale,
		BlockHeight: height,
		CreatedAt:   blockTime,
	}
	app.pendingWrites = append(app.pendingWrites, pendingWrite{writeType: "vote", data: voteRecord})

	metrics.VotesTotal.WithLabelValues(decision).Inc()

	// Check quorum — gather all votes for this memory (sorted by validator ID)
	app.checkAndApplyQuorum(vote.MemoryID, height, blockTime)

	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("vote recorded for memory %s", vote.MemoryID)}
}

func (app *SageApp) checkAndApplyQuorum(memoryID string, height int64, blockTime time.Time) {
	// app-v20 scope ballots use their pinned integer denominator. The unscoped
	// path below remains untouched and continues to use current PoE weighting.
	if app.postAppV20Fork(height) {
		ballot, err := app.badgerStore.GetScopeBallot(memoryID)
		if err != nil {
			app.logger.Error().Err(err).Str("memory_id", memoryID).Msg("scope ballot lookup failed during quorum")
			return
		}
		if ballot != nil {
			app.checkAndApplyScopedQuorum(*ballot, height, blockTime)
			return
		}
	}

	// Get all validators sorted
	validators := app.validators.GetAll()
	votes := make(map[string]bool)
	weights := make(map[string]float64)

	// v8.2: post-fork blocks consult PoEWeight; pre-fork blocks keep
	// the Phase-1 equal-weight branch so they replay byte-identical to
	// v8.1.2. Recorded on the same sage_fork_branch_total metric (with
	// fork="v8.2") so operators can confirm the gate flipped without
	// scraping logs.
	postFork := app.postV8_2Fork(height)
	recordV8_2Branch(postFork)
	deterministicPoE := app.postAppV29Fork(height)

	// v8.3: capture the memory's status BEFORE any SetMemoryHash write below,
	// so verdict-match crediting fires exactly once — on the transition INTO a
	// terminal state. A replayed vote on an already-committed/deprecated memory
	// re-enters here with priorStatus != "proposed" and credits nothing.
	// Fail-closed: any GetMemoryHash error (incl. not-found) leaves priorStatus
	// == "" (not "proposed"), so we never panic or mis-credit.
	creditVerdict := app.postV8_3Fork(height)
	recordV8_3Branch(creditVerdict)
	// app-v15 (v11): gate the terminal-status WRITE below on priorStatus==proposed
	// so a stale/replayed vote on an already-terminal memory cannot re-fire
	// SetMemoryHash - which would clobber a reclaimed co-commit's real content hash
	// to nil (committed branch) or flip it to deprecated. Capture priorStatus when
	// EITHER verdict-crediting (v8.3) or this guard is active.
	guardTerminalWrite := app.postAppV15Fork(height)
	var priorStatus string
	if creditVerdict || guardTerminalWrite {
		if _, st, err := app.badgerStore.GetMemoryHash(memoryID); err == nil {
			priorStatus = st
		}
	}
	// When the guard is active, only a currently-proposed memory may transition to
	// a terminal status here - the proposed -> committed/deprecated move is one-way.
	canWriteTerminal := !guardTerminalWrite || priorStatus == string(memory.StatusProposed)

	// v8.4: resolve the memory's domain so the weight loop can condition each
	// validator's vote on its verdict-correctness IN that domain. Domain
	// weighting engages only post-fork, for a recorded non-shared domain — shared
	// catch-alls (general, self) and unknown/legacy memories (no memdomain: key)
	// fall back to the v8.2 scalar weight, since subject-matter expertise is
	// meaningless there. isSharedDomain is height-aware (honours governance
	// promotions), keeping the gate deterministic across replicas.
	domainWeighting := app.postV8_4Fork(height)
	recordV8_4Branch(domainWeighting)
	var memDomain string
	if domainWeighting {
		if d, derr := app.badgerStore.GetMemoryDomain(memoryID); derr == nil {
			memDomain = d
		}
	}
	useDomainWeight := domainWeighting && memDomain != "" && !app.isSharedDomain(memDomain, height)

	app.logger.Debug().
		Str("memory_id", memoryID).
		Int("num_validators", len(validators)).
		Bool("post_v8_2_fork", postFork).
		Bool("post_v8_3_fork", creditVerdict).
		Bool("post_v8_4_fork", domainWeighting).
		Str("mem_domain", memDomain).
		Bool("use_domain_weight", useDomainWeight).
		Msg("checking quorum")

	for _, v := range validators {
		switch {
		case useDomainWeight:
			// v8.4: domain-conditional weight. The three global factors (accuracy,
			// recency, corroboration) come from the validator's vstats:<v> record,
			// recomputed live at quorum time via the shared helper; the domain
			// factor is its verdict-correctness EWMA in vstats_domain:<v>:<D>. All
			// inputs are committed on-chain state, so the per-memory weight is a
			// deterministic function of chain state (replay-stable). Weights are
			// the raw ComputeWeight outputs — NOT normalized — because HasQuorum is
			// ratio-only and every validator in THIS call takes this same branch
			// (useDomainWeight is a per-memory property), so the ratio is
			// well-defined without the per-epoch RepCap normalization (which, with
			// N<10 validators, would collapse all weights to equal and erase the
			// domain signal). Domain experts thus carry genuinely more weight on
			// in-domain memories. See docs/v8.4-PLAN.md.
			gStats, _ := app.badgerStore.GetValidatorStats(v.ID)
			var acc, rec, corr float64
			if deterministicPoE {
				acc, rec, corr = poeFactorsPostV29(gStats, height, blockTime)
			} else {
				acc, rec, corr = poeFactorsPostV83(gStats, height, blockTime)
			}
			// Domain accuracy defaults to the EWMA cold-start prior (0.5). A
			// decode error / nil record is treated as cold-start, mirroring the
			// nil-tolerance of the gStats path (poeFactorsPostV83's stats!=nil
			// guard) — a corrupt record is byte-identical across replicas, so this
			// stays deterministic rather than panicking one node into a halt.
			domainScore := poe.NewEWMATracker().Accuracy()
			if dStats, derr := app.badgerStore.GetValidatorDomainStats(v.ID, memDomain); derr == nil && dStats != nil {
				domTracker := poe.EWMATracker{
					WeightedSum: dStats.EWMAWeightedSum,
					WeightDenom: dStats.EWMAWeightDenom,
					Count:       int64(dStats.EWMACount), // #nosec G115 -- non-negative
				}
				if deterministicPoE {
					domainScore = domTracker.AccuracyDeterministic()
				} else {
					domainScore = domTracker.Accuracy()
				}
			}
			if deterministicPoE {
				weights[v.ID] = poe.ComputeWeightDeterministic(acc, domainScore, rec, corr)
			} else {
				weights[v.ID] = poe.ComputeWeight(acc, domainScore, rec, corr)
			}
		case postFork:
			// Bootstrap fallback (1/N) covers three cases: pre-first-epoch
			// chain, mid-epoch governance add, and defensive guard for a
			// missing poew:<id> entry. HasQuorum is ratio-only so the
			// transient mix of "real" and "1/N" weights doesn't move the
			// 2/3 threshold — see docs/v8.2-PLAN.md "Bootstrap fallback".
			weights[v.ID] = poeWeightOrFallback(v.PoEWeight, len(validators))
		default:
			weights[v.ID] = 1.0 // Phase 1, pre-fork
		}
		voteKey := fmt.Sprintf("vote:%s:%s", memoryID, v.ID)
		voteData, err := app.badgerStore.GetState(voteKey)
		if err == nil && voteData != nil {
			votes[v.ID] = string(voteData) == "accept"
			app.logger.Debug().
				Str("memory_id", memoryID).
				Str("validator", v.ID[:16]).
				Str("decision", string(voteData)).
				Float64("weight", weights[v.ID]).
				Msg("found vote")
		}
	}

	app.logger.Debug().
		Str("memory_id", memoryID).
		Int("votes_found", len(votes)).
		Int("validators", len(validators)).
		Msg("quorum check votes gathered")

	reached, acceptWeight, totalWeight := validator.CheckQuorum(votes, weights)
	// v8.3: track whether THIS call drives the memory to a terminal verdict,
	// and which one, so we credit verdict-match exactly once below.
	var becameTerminal, finalAccepted bool
	if canWriteTerminal && reached {
		// Transition to committed on-chain (BadgerDB). becameTerminal and the
		// off-chain status mirror are gated on the on-chain write SUCCEEDING — a
		// swallowed SetMemoryHash error must NOT leave us crediting a verdict (or
		// mirroring a committed status to Postgres) for a memory whose on-chain
		// status never actually changed. poe-drift audit finding.
		if err := app.setTerminalMemoryStatus(memoryID, string(memory.StatusCommitted), height); err == nil {
			app.logger.Info().
				Str("memory_id", memoryID).
				Int64("height", height).
				Float64("accept_weight", acceptWeight).
				Float64("total_weight", totalWeight).
				Msg("memory committed by quorum")
			becameTerminal, finalAccepted = true, true

			// Buffer PostgreSQL status update — flushes in Commit
			app.pendingWrites = append(app.pendingWrites, pendingWrite{
				writeType: "status_update",
				data: &statusUpdate{
					MemoryID: memoryID,
					Status:   memory.StatusCommitted,
					At:       blockTime,
				},
			})
		} else {
			app.logger.Error().Err(err).Str("memory_id", memoryID).Int64("height", height).
				Msg("commit status write failed — verdict NOT credited, status unchanged")
		}
	} else if canWriteTerminal && len(votes) >= len(validators) && len(validators) > 0 {
		// All validators voted but quorum not reached (e.g. 2-2 tie) — deprecate.
		// Without this, the memory stays "proposed" forever and the validator
		// ticker resubmits votes every 2 seconds, flooding the chain. Same
		// write-success gating as the committed branch above.
		if err := app.setTerminalMemoryStatus(memoryID, string(memory.StatusDeprecated), height); err == nil {
			app.logger.Info().
				Str("memory_id", memoryID).
				Int64("height", height).
				Float64("accept_weight", acceptWeight).
				Float64("total_weight", totalWeight).
				Int("votes", len(votes)).
				Int("validators", len(validators)).
				Msg("memory rejected — all validators voted, quorum not reached")
			becameTerminal, finalAccepted = true, false

			app.pendingWrites = append(app.pendingWrites, pendingWrite{
				writeType: "status_update",
				data: &statusUpdate{
					MemoryID: memoryID,
					Status:   memory.StatusDeprecated,
					At:       blockTime,
				},
			})
		} else {
			app.logger.Error().Err(err).Str("memory_id", memoryID).Int64("height", height).
				Msg("deprecate status write failed — verdict NOT credited, status unchanged")
		}
	}

	// v8.3: credit per-validator verdict-correctness EWMA + corroboration count
	// on the FIRST transition into a terminal verdict. priorStatus == proposed
	// guarantees once-only crediting (idempotent under replayed votes); the
	// challenge path (processMemoryChallenge) does not reach here, so it never
	// credits. Suppressed pre-fork → byte-identical replay.
	if creditVerdict && becameTerminal && priorStatus == string(memory.StatusProposed) {
		matches := make(map[string]bool, len(votes))
		for vid, votedAccept := range votes {
			matches[vid] = votedAccept == finalAccepted
		}
		var statsErr error
		if deterministicPoE {
			statsErr = app.badgerStore.UpdateVerdictStatsDeterministic(matches)
		} else {
			statsErr = app.badgerStore.UpdateVerdictStats(matches)
		}
		if statsErr != nil {
			app.logger.Error().Err(statsErr).Str("memory_id", memoryID).Msg("v8.3 verdict-stats update")
		}
		// v8.4: also credit per-domain verdict-correctness for non-shared domains,
		// so domainAccuracy(v, D) reflects how often v is right specifically in D.
		// Same once-per-terminal-transition guard (priorStatus == proposed) and the
		// same match map as the global credit above — the two are independent
		// accumulators (vstats: vs vstats_domain:<D>) fed from one event. Gated by
		// useDomainWeight, which implies postV8_4Fork (⟹ creditVerdict) and a
		// recorded non-shared domain; shared/unknown domains credit nothing
		// per-domain (quorum falls back to the global weight for them anyway).
		if useDomainWeight {
			if deterministicPoE {
				statsErr = app.badgerStore.UpdateDomainVerdictStatsDeterministic(memDomain, matches)
			} else {
				statsErr = app.badgerStore.UpdateDomainVerdictStats(memDomain, matches)
			}
			if statsErr != nil {
				app.logger.Error().Err(statsErr).Str("memory_id", memoryID).Str("domain", memDomain).Msg("v8.4 domain verdict-stats update")
			}
		}
	}
}

func memoryChallengeEvidenceHash(reason, evidence string) []byte {
	h := sha256.New()
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(len(reason)))
	_, _ = h.Write(length[:])
	_, _ = h.Write([]byte(reason))
	binary.BigEndian.PutUint64(length[:], uint64(len(evidence)))
	_, _ = h.Write(length[:])
	_, _ = h.Write([]byte(evidence))
	return h.Sum(nil)
}

func mergeChallengeElectorateV21(holders, corroborators []string, limit int) ([]string, bool) {
	set := make(map[string]struct{}, len(holders)+len(corroborators))
	for _, agentID := range holders {
		set[agentID] = struct{}{}
	}
	if len(set) > limit {
		return nil, true
	}
	truncated := false
	for _, agentID := range corroborators {
		if _, exists := set[agentID]; exists {
			continue
		}
		if len(set) == limit {
			truncated = true
			break
		}
		set[agentID] = struct{}{}
	}
	electorate := make([]string, 0, len(set))
	for agentID := range set {
		electorate = append(electorate, agentID)
	}
	sort.Strings(electorate)
	return electorate, truncated
}

func (app *SageApp) eligibleAppV23ChallengePrincipals(
	memoryID, domain string,
	candidates []string,
	verb store.AppV23DomainVerb,
	blockTime time.Time,
	height int64,
) ([]string, error) {
	classification, err := app.badgerStore.GetMemoryClassification(memoryID)
	if err != nil {
		return nil, err
	}
	shared := app.isSharedDomain(domain, height)
	grantEligibleResource := shared
	if !shared {
		owner, _, ownerErr := app.badgerStore.ResolveAppV23OwningAncestor(domain)
		if ownerErr != nil {
			return nil, ownerErr
		}
		// Match appV23DomainDecision: a stale grant cannot turn an ownerless
		// non-shared name into a mutable resource. Grants extend authority over
		// an existing owned resource (or an explicitly shared domain); they do
		// not imply domain-claim authority.
		grantEligibleResource = owner != ""
	}
	requiredLevel := uint8(1)
	switch verb {
	case store.AppV23VerbWrite:
		requiredLevel = 2
	case store.AppV23VerbModify:
		requiredLevel = 3
	}
	set := make(map[string]struct{}, len(candidates))
	for _, principalID := range candidates {
		authorization, authErr := app.badgerStore.AuthorizeAppV23PolicyPrincipalDomain(
			principalID, domain, verb, shared,
		)
		if errors.Is(authErr, badger.ErrKeyNotFound) {
			continue
		}
		if authErr != nil {
			return nil, authErr
		}
		// A profile or stale-policy hard denial is final. In particular, an
		// explicit grant must never resurrect Companion writes to foreign or
		// shared domains, ReadOnly mutations, or obsolete Admin generations.
		if authorization.ExplicitDeny {
			continue
		}
		allowed := authorization.Allowed
		if !allowed && grantEligibleResource {
			hasGrant, grantErr := app.badgerStore.HasAppV23AccessOrAncestor(
				domain, principalID, requiredLevel, blockTime, shared,
			)
			if grantErr != nil {
				return nil, grantErr
			}
			allowed = hasGrant
		}
		if !allowed {
			continue
		}
		enrollment, enrollmentErr := app.badgerStore.GetAppV23Enrollment(principalID)
		if errors.Is(enrollmentErr, badger.ErrKeyNotFound) {
			continue
		}
		if enrollmentErr != nil {
			return nil, enrollmentErr
		}
		if enrollment != nil && enrollment.Active && enrollment.Clearance >= classification {
			set[principalID] = struct{}{}
		}
	}
	eligible := make([]string, 0, len(set))
	for principalID := range set {
		eligible = append(eligible, principalID)
	}
	sort.Strings(eligible)
	return eligible, nil
}

func (app *SageApp) eligibleCanonicalCorroboratorsV21(
	memoryID, domain string,
	candidates []string,
	blockTime time.Time,
	height int64,
) ([]string, error) {
	if app.postAppV23Rules(height) {
		return app.eligibleAppV23ChallengePrincipals(
			memoryID, domain, candidates, store.AppV23VerbRead, blockTime, height,
		)
	}
	eligible := make([]string, 0, len(candidates))
	for _, agentID := range candidates {
		isOwner, err := app.badgerStore.IsDomainOwnerOrAncestor(domain, agentID)
		if err != nil {
			return nil, err
		}
		hasRead, err := app.badgerStore.HasAccessOrAncestor(domain, agentID, 1, blockTime)
		if err != nil {
			return nil, err
		}
		if isOwner || hasRead {
			eligible = append(eligible, agentID)
		}
	}
	return eligible, nil
}

func (app *SageApp) processMemoryChallenge(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	challenge := parsedTx.MemoryChallenge
	if challenge == nil {
		return &abcitypes.ExecTxResult{Code: 15, Log: "missing challenge payload"}
	}

	// Verify challenger identity.
	challengerCredentialID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 15, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	if app.postAppV23Rules(height) {
		withinClearance, clearanceErr := app.appV23MemoryWithinClearance(challengerCredentialID, challenge.MemoryID)
		if clearanceErr != nil || !withinClearance {
			return appV23ControlDenied()
		}
	}
	challengerID, err := app.appV23PrincipalIDForCredential(challengerCredentialID, height)
	if err != nil {
		return appV23ControlDenied()
	}
	challengerSignerID := challengerCredentialID

	// app-v21 challenge rounds freeze their electorate at opening. Later grant
	// churn must not add a new voter or remove a snapshotted one, so an already
	// open v21 record becomes the authorization source for endorsements. Fresh
	// challenges and legacy app-v17 records still use the live modify check.
	postV21 := app.postAppV21Fork(height)
	var weightedRecord *store.ChallengeRecordV21
	if postV21 {
		weightedRecord, err = app.badgerStore.GetChallengeRecordV21(challenge.MemoryID)
		if err != nil {
			return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: app-v21 challenge record lookup failed: %v", err)}
		}
	}

	// app-v15 (verb-ladder): deprecation is the privileged "modify" verb. PRE-FORK
	// ANY authenticated agent could deprecate ANY memory by client-supplied ID —
	// the ungated-deprecate hole. POST-FORK the challenger must be the domain
	// owner/ancestor-owner OR hold a level-3 (modify) grant on the memory's domain.
	// All inputs derive from committed BadgerDB state + the consensus blockTime —
	// no time.Now, no remote call, no per-node cache — so every replica reaches the
	// same verdict. The whole block is skipped pre-fork (postAppV15Rules is false on
	// every existing chain and on the activation block itself, strict >), so
	// historical blocks replay byte-identically. Every reject returns BEFORE the
	// SetMemoryHash deprecate below, so a rejected challenge never mutates Badger or
	// the AppHash (same validate-before-write discipline as processMemorySubmit).
	postV15 := app.postAppV15Rules(height)
	recordAppV15Branch(postV15)
	var domain string
	if postV15 {
		var dErr error
		domain, dErr = app.badgerStore.GetMemoryDomain(challenge.MemoryID)
		if dErr != nil {
			return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: domain lookup failed: %v", dErr)}
		}
		if domain == "" {
			// No recorded domain. Under app-v16, split the reject so integrators can
			// tell a real LEGACY memory (exists on-chain but predates the app-v8.4
			// memdomain: key) from a bogus/never-submitted ID, and point them at the
			// remediation. BOTH still deny — we never bypass the modify gate here
			// (that was the ungated-deprecate hole); the fix is an
			// OpMemoryDomainRepair governance backfill of the domain, after which
			// normal deprecation authorizes. Fork-gated (postAppV16Rules, strict >),
			// so pre-fork blocks keep the original single message and replay
			// byte-identically.
			if app.postAppV16Rules(height) {
				if _, _, hErr := app.badgerStore.GetMemoryHash(challenge.MemoryID); hErr == nil {
					return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: memory %s has no recorded domain (legacy memory predating app-v8.4); deprecation is blocked until its domain is repaired via an OpMemoryDomainRepair governance proposal", challenge.MemoryID)}
				}
				return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: unknown memory %s (no memory record and no recorded domain); not authorized to deprecate", challenge.MemoryID)}
			}
			// Legacy/undomained memory, or a memoryID that was never submitted:
			// nothing to authorize against. Deny-by-default rather than bypass the
			// modify gate (a pre-v8.4 memory with no memdomain: key, or a bogus ID).
			return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: memory %s has no recorded domain; not authorized to deprecate", challenge.MemoryID)}
		}
		if weightedRecord != nil {
			i := sort.SearchStrings(weightedRecord.Electorate, challengerID)
			if i == len(weightedRecord.Electorate) || weightedRecord.Electorate[i] != challengerID {
				return &abcitypes.ExecTxResult{Code: 92, Log: fmt.Sprintf("challenge: agent %s is not in memory %s's snapshotted app-v21 challenge electorate", challengerID[:16], challenge.MemoryID)}
			}
		} else {
			if app.postAppV23Rules(height) {
				v23Modify, denialCode, decisionErr := app.appV23DomainDecision(
					parsedTx, challengerCredentialID, domain, store.AppV23VerbModify, height, blockTime,
				)
				if decisionErr != nil {
					return &abcitypes.ExecTxResult{Code: 91, Log: "challenge: app-v23 authorization failed"}
				}
				if !v23Modify && (denialCode == authzdenial.CodeMissingWriteGrant ||
					denialCode == authzdenial.CodeManagerScopeDenied) {
					authorID, authorErr := app.appV27StaticSharedAuthorPrincipal(
						challenge.MemoryID, domain, height, blockTime,
					)
					if authorErr != nil {
						return &abcitypes.ExecTxResult{Code: 91, Log: "challenge: app-v27 author authorization failed"}
					}
					v23Modify = authorID != "" && authorID == challengerID
					if v23Modify {
						denialCode = ""
					}
				}
				if denialCode != "" {
					return appV23Denial(denialCode)
				}
				if !v23Modify {
					return &abcitypes.ExecTxResult{Code: 92, Log: fmt.Sprintf("challenge: agent %s not authorized to deprecate memory %s (need domain ownership or a level-3 modify grant)", challengerID[:16], challenge.MemoryID)}
				}
			} else {
				isAdmin, adErr := app.badgerStore.IsDomainOwnerOrAncestor(domain, challengerID)
				if adErr != nil {
					return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: domain-owner lookup failed: %v", adErr)}
				}
				hasModify, hErr := app.badgerStore.HasAccessOrAncestor(domain, challengerID, 3, blockTime)
				if hErr != nil {
					return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: access lookup failed: %v", hErr)}
				}
				if !isAdmin && !hasModify {
					return &abcitypes.ExecTxResult{Code: 92, Log: fmt.Sprintf("challenge: agent %s not authorized to deprecate memory %s (need domain ownership or a level-3 modify grant)", challengerID[:16], challenge.MemoryID)}
				}
			}
		}
	}

	// app-v21: corroboration-weighted challenge rounds. Existing app-v17 open
	// records deliberately finish under the legacy two-phase machine below; a
	// new v21 round is opened only over a live committed memory.
	weightedFallbackLegacy := false
	if postV21 {
		_, priorStatus, priorErr := app.badgerStore.GetMemoryHash(challenge.MemoryID)
		if priorErr != nil {
			return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: memory lookup failed: %v", priorErr)}
		}

		if weightedRecord != nil {
			var resolvedHash []byte
			if _, scopedHash, scopedErr := app.scopedLifecycleState(challenge.MemoryID, height); scopedErr != nil {
				return &abcitypes.ExecTxResult{Code: 16, Log: "challenge: " + scopedErr.Error()}
			} else if scopedHash != nil {
				resolvedHash = scopedHash
			}
			resolvedHash, err = app.terminalResolutionHash(challenge.MemoryID, resolvedHash, height)
			if err != nil {
				return &abcitypes.ExecTxResult{Code: 16, Log: "challenge: " + err.Error()}
			}
			outcome, endorseErr := app.badgerStore.EndorseChallengeV21(store.EndorseChallengeV21Input{
				MemoryID:         challenge.MemoryID,
				ChallengerID:     challengerID,
				ExecutionHeight:  height,
				ChallengedStatus: string(memory.StatusChallenged),
				ResolvedStatus:   string(memory.StatusDeprecated),
				ResolvedHash:     resolvedHash,
				EvidenceHash:     memoryChallengeEvidenceHash(challenge.Reason, challenge.Evidence),
			})
			if endorseErr != nil {
				switch {
				case errors.Is(endorseErr, store.ErrChallengeV21AlreadyVoted):
					return &abcitypes.ExecTxResult{Code: 93, Log: fmt.Sprintf("challenge: agent %s already challenged memory %s in app-v21 round %d", challengerID[:16], challenge.MemoryID, weightedRecord.Round)}
				case errors.Is(endorseErr, store.ErrChallengeV21NotEligible):
					return &abcitypes.ExecTxResult{Code: 92, Log: fmt.Sprintf("challenge: agent %s is not eligible for memory %s's app-v21 round", challengerID[:16], challenge.MemoryID)}
				default:
					return &abcitypes.ExecTxResult{Code: 16, Log: "challenge: " + endorseErr.Error()}
				}
			}

			app.pendingWrites = append(app.pendingWrites, pendingWrite{
				writeType: "challenge",
				data: &store.ChallengeEntry{
					MemoryID: challenge.MemoryID, ChallengerID: challengerSignerID,
					Reason: challenge.Reason, Evidence: challenge.Evidence,
					BlockHeight: height, CreatedAt: blockTime,
				},
			})
			nextStatus := memory.StatusChallenged
			if outcome.Resolved {
				nextStatus = memory.StatusDeprecated
			}
			app.pendingWrites = append(app.pendingWrites, pendingWrite{
				writeType: "status_update",
				data: &statusUpdate{
					MemoryID: challenge.MemoryID, Status: nextStatus, At: blockTime,
					DisputedHeight: weightedRecord.ExecutionHeight,
					DisputedQuorum: weightedRecord.RequiredChallengers,
				},
			})
			metrics.ChallengesTotal.Inc()
			if outcome.Resolved {
				return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf(
					"memory %s app-v21 challenge reached %d/%d distinct challengers → deprecated by %s",
					challenge.MemoryID, outcome.Record.ChallengerCount, outcome.Record.RequiredChallengers, challengerID[:16])}
			}
			return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf(
				"memory %s challenged under app-v21 weighted policy (%d/%d distinct challengers)",
				challenge.MemoryID, outcome.Record.ChallengerCount, outcome.Record.RequiredChallengers)}
		}

		// A challenged memory with only the legacy app-v17 record must finish
		// under that record's original rules; never reinterpret its threshold at
		// the app-v21 boundary.
		if priorStatus == string(memory.StatusChallenged) {
			legacyRecord, legacyErr := app.badgerStore.GetChallengeRecord(challenge.MemoryID)
			if legacyErr != nil {
				return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: legacy challenge record lookup failed: %v", legacyErr)}
			}
			if legacyRecord == nil {
				return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: memory %s is challenged but has no legacy or app-v21 challenge record", challenge.MemoryID)}
			}
			// Continue into the legacy app-v17 confirm path below.
		} else {
			if priorStatus != string(memory.StatusCommitted) {
				return &abcitypes.ExecTxResult{Code: 94, Log: fmt.Sprintf(
					"challenge: app-v21 weighted policy only opens over committed memories (memory %s is %q)",
					challenge.MemoryID, priorStatus)}
			}
			var holders []string
			var holdersOverLimit bool
			var holdersErr error
			if app.postAppV23Rules(height) {
				holders, holdersOverLimit, holdersErr = app.badgerStore.AppV23ModifyVerbHoldersUpTo(
					domain, app.isSharedDomain(domain, height), blockTime,
					store.MaxChallengeElectorateV21,
				)
			} else {
				holders, holdersOverLimit, holdersErr = app.badgerStore.ModifyVerbHoldersUpTo(
					domain, blockTime, store.MaxChallengeElectorateV21,
				)
			}
			if holdersErr != nil {
				if errors.Is(holdersErr, store.ErrChallengeV21PrefixScanLimit) {
					return &abcitypes.ExecTxResult{Code: 95, Log: "challenge: modify-holder scan exceeded bounded work before an exact electorate could be determined"}
				}
				return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: modify-holder enumeration failed: %v", holdersErr)}
			}
			if holdersOverLimit {
				// A finite consensus record must remain bounded, but overflow must
				// not make the memory impossible to challenge. Preserve app-v17's
				// bounded two-party fallback for this exceptional large modifier
				// roster. The fresh v21 enumerator stops at limit+1, so reaching
				// this branch never performs an unbounded grant scan.
				weightedFallbackLegacy = true
				app.logger.Warn().
					Str("memory_id", challenge.MemoryID).
					Str("domain", domain).
					Int("electorate_limit", store.MaxChallengeElectorateV21).
					Msg("app-v21 challenge electorate exceeds bounded record; using legacy app-v17 two-party fallback")
				goto legacyChallengePolicy
			}
			if app.postAppV23Rules(height) {
				additional, additionalOverLimit, additionalErr := app.badgerStore.AppV23AdditionalModifyHolders(
					domain, app.isSharedDomain(domain, height), store.MaxChallengeElectorateV21,
				)
				if additionalErr != nil {
					return &abcitypes.ExecTxResult{Code: 91, Log: "challenge: app-v23 modify-holder enumeration failed"}
				}
				var mergedOverLimit bool
				holders, mergedOverLimit = mergeAppV23Holders(
					holders, additional, store.MaxChallengeElectorateV21,
				)
				if additionalOverLimit || mergedOverLimit {
					weightedFallbackLegacy = true
					goto legacyChallengePolicy
				}
				holders, additionalErr = app.eligibleAppV23ChallengePrincipals(
					challenge.MemoryID, domain, holders, store.AppV23VerbModify,
					blockTime, height,
				)
				if additionalErr != nil {
					return &abcitypes.ExecTxResult{Code: 91, Log: "challenge: app-v23 modify-holder classification filter failed"}
				}
				authorID, authorErr := app.appV27StaticSharedAuthorPrincipal(
					challenge.MemoryID, domain, height, blockTime,
				)
				if authorErr != nil {
					return &abcitypes.ExecTxResult{Code: 91, Log: "challenge: app-v27 author electorate lookup failed"}
				}
				if authorID != "" {
					var authorOverLimit bool
					holders, authorOverLimit = mergeAppV23Holders(
						holders, []string{authorID}, store.MaxChallengeElectorateV21,
					)
					if authorOverLimit {
						weightedFallbackLegacy = true
						goto legacyChallengePolicy
					}
				}
			}

			corroborators, corroboratorScanTruncated, corroboratorsErr := app.badgerStore.ListCanonicalCorroboratorsV21UpTo(
				challenge.MemoryID, challengerID, store.MaxChallengeCorroboratorScanV21,
			)
			if corroboratorsErr != nil {
				if errors.Is(corroboratorsErr, store.ErrChallengeV21PrefixScanLimit) {
					return &abcitypes.ExecTxResult{Code: 95, Log: "challenge: canonical corroborator scan exceeded bounded work before an exact electorate could be determined"}
				}
				return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: canonical corroborator enumeration failed: %v", corroboratorsErr)}
			}
			corroborators, corroboratorsErr = app.eligibleCanonicalCorroboratorsV21(
				challenge.MemoryID, domain, corroborators, blockTime, height,
			)
			if corroboratorsErr != nil {
				return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: canonical corroborator authorization failed: %v", corroboratorsErr)}
			}
			electorate, electorateOverLimit := mergeChallengeElectorateV21(
				holders, corroborators, store.MaxChallengeElectorateV21,
			)
			if corroboratorScanTruncated && len(electorate) < store.MaxChallengeElectorateV21 {
				// Pre-v21 markers were not read-authorized at write time. If they
				// consume the bounded raw scan before the eligible committee is
				// full, later canonical supporters may still exist. Fail closed
				// rather than misclassify an indeterminate suffix as k=0.
				return &abcitypes.ExecTxResult{Code: 95, Log: fmt.Sprintf(
					"challenge: canonical corroborator scan reached %d markers before a complete bounded read-authorized electorate could be determined",
					store.MaxChallengeCorroboratorScanV21,
				)}
			}
			if corroboratorScanTruncated || electorateOverLimit {
				// The full supporter set is larger than one bounded record. Keep
				// the deterministic canonical prefix that fits alongside every
				// modify holder. Every supporter counted below remains in the
				// frozen electorate, so the resulting threshold stays reachable.
				app.logger.Warn().
					Str("memory_id", challenge.MemoryID).
					Str("domain", domain).
					Int("electorate_limit", store.MaxChallengeElectorateV21).
					Msg("app-v21 canonical corroborators exceed bounded electorate; using deterministic supporter committee")
			}

			var resolvedHash []byte
			if _, scopedHash, scopedErr := app.scopedLifecycleState(challenge.MemoryID, height); scopedErr != nil {
				return &abcitypes.ExecTxResult{Code: 16, Log: "challenge: " + scopedErr.Error()}
			} else if scopedHash != nil {
				resolvedHash = scopedHash
			}
			resolvedHash, err = app.terminalResolutionHash(challenge.MemoryID, resolvedHash, height)
			if err != nil {
				return &abcitypes.ExecTxResult{Code: 16, Log: "challenge: " + err.Error()}
			}
			outcome, openErr := app.badgerStore.OpenChallengeV21(store.OpenChallengeV21Input{
				MemoryID: challenge.MemoryID, OpenerID: challengerID, Domain: domain,
				ExecutionHeight: height, ExpectedPriorStatus: string(memory.StatusCommitted),
				ChallengedStatus: string(memory.StatusChallenged),
				ResolvedStatus:   string(memory.StatusDeprecated),
				ResolvedHash:     resolvedHash,
				Electorate:       electorate,
				EvidenceHash:     memoryChallengeEvidenceHash(challenge.Reason, challenge.Evidence),
			})
			if openErr != nil {
				switch {
				case errors.Is(openErr, store.ErrChallengeV21ElectorateLimit):
					return &abcitypes.ExecTxResult{Code: 95, Log: "challenge: " + openErr.Error()}
				case errors.Is(openErr, store.ErrChallengeV21NotEligible):
					return &abcitypes.ExecTxResult{Code: 92, Log: fmt.Sprintf("challenge: agent %s is not in the app-v21 modify-holder electorate", challengerID[:16])}
				default:
					return &abcitypes.ExecTxResult{Code: 16, Log: "challenge: " + openErr.Error()}
				}
			}

			app.pendingWrites = append(app.pendingWrites, pendingWrite{
				writeType: "challenge",
				data: &store.ChallengeEntry{
					MemoryID: challenge.MemoryID, ChallengerID: challengerSignerID,
					Reason: challenge.Reason, Evidence: challenge.Evidence,
					BlockHeight: height, CreatedAt: blockTime,
				},
			})
			nextStatus := memory.StatusChallenged
			if outcome.Resolved {
				nextStatus = memory.StatusDeprecated
			}
			app.pendingWrites = append(app.pendingWrites, pendingWrite{
				writeType: "status_update",
				data: &statusUpdate{
					MemoryID: challenge.MemoryID, Status: nextStatus, At: blockTime,
					DisputedHeight: height, DisputedQuorum: outcome.Record.RequiredChallengers,
				},
			})
			metrics.ChallengesTotal.Inc()
			if outcome.Resolved {
				return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf(
					"memory %s deprecated under app-v21 weighted policy (0 eligible corroborators; 1/1 challenger)",
					challenge.MemoryID)}
			}
			return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf(
				"memory %s challenged under app-v21 weighted policy (1/%d distinct challengers; %d eligible corroborators)",
				challenge.MemoryID, outcome.Record.RequiredChallengers, outcome.Record.EligibleCorroborators)}
		}
	}

legacyChallengePolicy:
	// app-v17 (C3): quorum-scaled two-phase challenge. Where more than one agent
	// can modify a memory's domain, a single challenger no longer deprecates
	// unilaterally — the memory is parked CHALLENGED pending either a SECOND
	// distinct modify-verb holder's CONFIRM (deprecate) or any holder's REINSTATE
	// (recommit, TxTypeMemoryReinstate). When the modify-verb-holder count is <= 1
	// (personal nodes) the outcome is byte-identical to the legacy one-strike
	// deprecate below — zero observable change. Every input is committed Badger
	// state read at blockTime; the whole block is skipped pre-fork (postAppV17Rules
	// is false on every existing chain and on the activation block itself, strict
	// >), so historical blocks replay byte-identically, and each reject returns
	// BEFORE any write.
	if app.postAppV17Rules(height) {
		// priorHash/priorStatus are read once. A never-submitted or nil-hash memory
		// reads ("", "") on error — treated as a fresh (non-challenged) target.
		priorHash, priorStatus, _ := app.badgerStore.GetMemoryHash(challenge.MemoryID)

		// CONFIRM phase: the memory is ALREADY parked CHALLENGED. The authz gate
		// above proved this challenger holds the modify verb; a DISTINCT holder
		// finalizes the deprecation, but the ORIGINAL challenger cannot confirm
		// their own challenge (that would collapse two-phase back into one-strike).
		// C-D3: the persisted quorum is NEVER re-measured here.
		if priorStatus == string(memory.StatusChallenged) {
			rec, rErr := app.badgerStore.GetChallengeRecord(challenge.MemoryID)
			if rErr != nil {
				return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: challenge record lookup failed: %v", rErr)}
			}
			if rec == nil {
				return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: memory %s is challenged but has no open challenge record", challenge.MemoryID)}
			}
			if rec.ChallengerID == challengerID {
				return &abcitypes.ExecTxResult{Code: 93, Log: fmt.Sprintf("challenge: agent %s already opened this challenge; a DISTINCT modify-verb holder must confirm", challengerID[:16])}
			}
			// Confirm → deprecated (terminal). Unscoped memories retain the legacy
			// nil-hash shape; app-v20 scoped memories preserve their canonical hash
			// so state-sync projection recovery remains verifiable.
			var resolvedHash []byte
			if _, scopedHash, scopedErr := app.scopedLifecycleState(challenge.MemoryID, height); scopedErr != nil {
				return &abcitypes.ExecTxResult{Code: 16, Log: "challenge: " + scopedErr.Error()}
			} else if scopedHash != nil {
				resolvedHash = scopedHash
			}
			resolvedHash, err = app.terminalResolutionHash(challenge.MemoryID, resolvedHash, height)
			if err != nil {
				return &abcitypes.ExecTxResult{Code: 16, Log: "challenge: " + err.Error()}
			}
			if err := app.badgerStore.ResolveChallenge(challenge.MemoryID, resolvedHash, string(memory.StatusDeprecated)); err != nil {
				return &abcitypes.ExecTxResult{Code: 16, Log: err.Error()}
			}
			app.pendingWrites = append(app.pendingWrites, pendingWrite{
				writeType: "challenge",
				data: &store.ChallengeEntry{
					MemoryID:     challenge.MemoryID,
					ChallengerID: challengerSignerID,
					Reason:       challenge.Reason,
					Evidence:     challenge.Evidence,
					BlockHeight:  height,
					CreatedAt:    blockTime,
				},
			})
			app.pendingWrites = append(app.pendingWrites, pendingWrite{
				writeType: "status_update",
				data:      &statusUpdate{MemoryID: challenge.MemoryID, Status: memory.StatusDeprecated, At: blockTime},
			})
			metrics.ChallengesTotal.Inc()
			return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("memory %s challenge confirmed → deprecated by %s", challenge.MemoryID, challengerID[:16])}
		}

		// FRESH challenge: count the distinct modify-verb holders on the domain at
		// THIS execution height (C-D3: persisted in the challenge record, never
		// re-measured at confirm/reinstate).
		var holders []string
		if weightedFallbackLegacy {
			// The bounded v21 scan already proved at least limit+1 effective
			// electorate members. app-v17 resolution needs only to distinguish
			// one holder from multiple holders; a bounded sentinel preserves that
			// behavior without repeating the historical unbounded enumeration.
			holders = make([]string, store.MaxChallengeElectorateV21+1)
		} else {
			var hsErr error
			if app.postAppV23Rules(height) {
				var overLimit bool
				holders, overLimit, hsErr = app.badgerStore.AppV23ModifyVerbHoldersUpTo(
					domain, app.isSharedDomain(domain, height), blockTime,
					store.MaxChallengeElectorateV21,
				)
				if overLimit {
					holders = make([]string, store.MaxChallengeElectorateV21+1)
				}
			} else {
				holders, hsErr = app.badgerStore.ModifyVerbHolders(domain, blockTime)
			}
			if hsErr != nil {
				return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("challenge: modify-holder enumeration failed: %v", hsErr)}
			}
			if app.postAppV23Rules(height) {
				additional, overLimit, additionalErr := app.badgerStore.AppV23AdditionalModifyHolders(
					domain, app.isSharedDomain(domain, height), store.MaxChallengeElectorateV21,
				)
				if additionalErr != nil {
					return &abcitypes.ExecTxResult{Code: 91, Log: "challenge: app-v23 modify-holder enumeration failed"}
				}
				if overLimit {
					holders = make([]string, store.MaxChallengeElectorateV21+1)
				} else if merged, mergedOver := mergeAppV23Holders(
					holders, additional, store.MaxChallengeElectorateV21,
				); mergedOver {
					holders = make([]string, store.MaxChallengeElectorateV21+1)
				} else {
					holders = merged
				}
				if !overLimit && len(holders) <= store.MaxChallengeElectorateV21 {
					holders, additionalErr = app.eligibleAppV23ChallengePrincipals(
						challenge.MemoryID, domain, holders, store.AppV23VerbModify,
						blockTime, height,
					)
					if additionalErr != nil {
						return &abcitypes.ExecTxResult{Code: 91, Log: "challenge: app-v23 modify-holder classification filter failed"}
					}
					authorID, authorErr := app.appV27StaticSharedAuthorPrincipal(
						challenge.MemoryID, domain, height, blockTime,
					)
					if authorErr != nil {
						return &abcitypes.ExecTxResult{Code: 91, Log: "challenge: app-v27 author holder lookup failed"}
					}
					if authorID != "" {
						if merged, mergedOver := mergeAppV23Holders(
							holders, []string{authorID}, store.MaxChallengeElectorateV21,
						); mergedOver {
							holders = make([]string, store.MaxChallengeElectorateV21+1)
						} else {
							holders = merged
						}
					}
				}
			}
		}
		if len(holders) >= 2 && priorStatus == string(memory.StatusCommitted) {
			// >= 2 holders AND the target is a live COMMITTED memory: park
			// CHALLENGED. The priorStatus==committed guard is load-bearing — it
			// confines the two-phase machine to committed memories so it can never
			// REVERSE a terminal state or SKIP validation. Without it a single
			// modify-verb holder could park a `deprecated` memory (then reinstate
			// it, resurrecting a two-holder deprecation) or a still-`proposed` one
			// (bypassing the content-validation quorum and committing it straight
			// through reinstate). A non-committed target (deprecated / proposed /
			// validated) instead falls through to the legacy one-strike deprecate
			// below: idempotent for an already-deprecated memory (SetMemoryHash(nil,
			// deprecated) keeps it deprecated) and byte-identical to pre-fork
			// otherwise. Keep the prior content hash on the memory record (do NOT
			// nil it) so a later reinstate restores the real memory, not a hash-less
			// husk; also persist it in the challenge record as the authoritative
			// restoration source.
			if err := app.badgerStore.OpenChallenge(challenge.MemoryID, priorHash, string(memory.StatusChallenged), &store.ChallengeRecord{
				ChallengerID:    challengerID,
				Domain:          domain,
				ExecutionHeight: height,
				QuorumCount:     uint32(len(holders)), // #nosec G115 -- holder count fits in uint32
				PriorHash:       priorHash,
				PriorStatus:     priorStatus,
			}); err != nil {
				return &abcitypes.ExecTxResult{Code: 16, Log: err.Error()}
			}
			app.pendingWrites = append(app.pendingWrites, pendingWrite{
				writeType: "challenge",
				data: &store.ChallengeEntry{
					MemoryID:     challenge.MemoryID,
					ChallengerID: challengerSignerID,
					Reason:       challenge.Reason,
					Evidence:     challenge.Evidence,
					BlockHeight:  height,
					CreatedAt:    blockTime,
				},
			})
			app.pendingWrites = append(app.pendingWrites, pendingWrite{
				writeType: "status_update",
				data: &statusUpdate{
					MemoryID:       challenge.MemoryID,
					Status:         memory.StatusChallenged,
					At:             blockTime,
					DisputedHeight: height,
					DisputedQuorum: uint32(len(holders)), // #nosec G115 -- holder count fits in uint32
				},
			})
			metrics.ChallengesTotal.Inc()
			return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("memory %s challenged (quorum %d) by %s — awaiting confirm/reinstate", challenge.MemoryID, len(holders), challengerID[:16])}
		}
		// count <= 1, or a non-committed target (deprecated/proposed/validated):
		// fall through to the legacy one-strike deprecate below.
	}

	// A challenge that passes BFT consensus (included in a block) is decisive —
	// the memory is deprecated immediately. The block inclusion IS the consensus.
	// A pending scoped ballot transitions atomically with the ordinary status;
	// an already-committed ballot remains the historical acceptance proof while
	// the later lifecycle status changes and retains the canonical content hash.
	if scopedBallot, scopedHash, scopedErr := app.scopedLifecycleState(challenge.MemoryID, height); scopedErr != nil {
		return &abcitypes.ExecTxResult{Code: 16, Log: "challenge: " + scopedErr.Error()}
	} else if scopedBallot != nil && scopedBallot.State == scope.BallotPending {
		if err := app.badgerStore.SetScopedMemoryVerdict(challenge.MemoryID, scope.BallotDeprecated); err != nil {
			return &abcitypes.ExecTxResult{Code: 16, Log: err.Error()}
		}
	} else if scopedBallot != nil {
		if err := app.badgerStore.SetMemoryHash(challenge.MemoryID, scopedHash, string(memory.StatusDeprecated)); err != nil {
			return &abcitypes.ExecTxResult{Code: 16, Log: err.Error()}
		}
	} else if err := app.setTerminalMemoryStatus(challenge.MemoryID, string(memory.StatusDeprecated), height); err != nil {
		return &abcitypes.ExecTxResult{Code: 16, Log: err.Error()}
	}

	// Buffer challenge audit trail to off-chain store.
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "challenge",
		data: &store.ChallengeEntry{
			MemoryID:     challenge.MemoryID,
			ChallengerID: challengerSignerID,
			Reason:       challenge.Reason,
			Evidence:     challenge.Evidence,
			BlockHeight:  height,
			CreatedAt:    blockTime,
		},
	})

	// Buffer status update — deprecated immediately.
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "status_update",
		data: &statusUpdate{
			MemoryID: challenge.MemoryID,
			Status:   memory.StatusDeprecated,
			At:       blockTime,
		},
	})

	metrics.ChallengesTotal.Inc()
	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("memory %s deprecated by %s", challenge.MemoryID, challengerID[:16])}
}

// processMemoryReinstate handles TxTypeMemoryReinstate (v11.5 / app-v17): the
// second phase of the quorum-scaled two-phase challenge. It moves a CHALLENGED
// memory back to committed, restoring the real content hash captured in the
// on-chain challenge record so the memory is not left a hash-less husk. Any
// distinct modify-verb holder may reinstate; the ORIGINAL challenger may always
// withdraw their own challenge this way, even after losing the grant that opened
// it. Dual-gated with the CheckTx pre-fork reject: pre-fork it returns Code
// 10 ("unknown tx type") and mutates nothing, so a chain that never activates
// app-v17 replays byte-identically. Every reject returns BEFORE any write.
func (app *SageApp) processMemoryReinstate(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	postFork := app.postAppV17Rules(height)
	if !postFork {
		return &abcitypes.ExecTxResult{Code: 10, Log: "unknown tx type"}
	}
	rein := parsedTx.MemoryReinstate
	if rein == nil {
		return &abcitypes.ExecTxResult{Code: 15, Log: "missing reinstate payload"}
	}

	agentCredentialID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 15, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	if app.postAppV23Rules(height) {
		withinClearance, clearanceErr := app.appV23MemoryWithinClearance(agentCredentialID, rein.MemoryID)
		if clearanceErr != nil || !withinClearance {
			return appV23ControlDenied()
		}
	}
	agentID, err := app.appV23PrincipalIDForCredential(agentCredentialID, height)
	if err != nil {
		return appV23ControlDenied()
	}
	reinstateDomain := ""
	if app.postAppV23Rules(height) {
		reinstateDomain, err = app.badgerStore.GetMemoryDomain(rein.MemoryID)
		if err != nil || reinstateDomain == "" {
			return appV23ControlDenied()
		}
	}
	appendExactReinstateAudit := func() {
		if !app.postAppV23Rules(height) {
			return
		}
		app.pendingWrites = append(app.pendingWrites, pendingWrite{
			writeType: "access_log",
			data: &store.AccessLogEntry{
				AgentID: agentCredentialID, Domain: reinstateDomain,
				Action: "memory_reinstate", MemoryIDs: []string{rein.MemoryID},
				BlockHeight: height, CreatedAt: blockTime,
			},
		})
	}

	// The memory must currently be CHALLENGED. Reinstating anything else
	// (never-challenged, already committed, already deprecated, or double-
	// reinstate of an already-reinstated memory) is an invalid transition and is
	// cleanly rejected without any state write.
	_, status, mErr := app.badgerStore.GetMemoryHash(rein.MemoryID)
	if mErr != nil {
		return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("reinstate: memory %s not found", rein.MemoryID)}
	}
	if status != string(memory.StatusChallenged) {
		return &abcitypes.ExecTxResult{Code: 94, Log: fmt.Sprintf("reinstate: memory %s is not challenged (status=%s)", rein.MemoryID, status)}
	}
	var weightedRecord *store.ChallengeRecordV21
	if app.postAppV21Fork(height) {
		weightedRecord, mErr = app.badgerStore.GetChallengeRecordV21(rein.MemoryID)
		if mErr != nil {
			return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("reinstate: app-v21 challenge record lookup failed: %v", mErr)}
		}
	}
	if weightedRecord != nil {
		i := sort.SearchStrings(weightedRecord.Electorate, agentID)
		eligible := i < len(weightedRecord.Electorate) && weightedRecord.Electorate[i] == agentID
		if !eligible {
			authorID, authorErr := app.appV27StaticSharedAuthorPrincipal(
				rein.MemoryID, reinstateDomain, height, blockTime,
			)
			if authorErr != nil {
				return &abcitypes.ExecTxResult{Code: 91, Log: "reinstate: app-v27 author authorization failed"}
			}
			eligible = authorID != "" && authorID == agentID
		}
		if !eligible {
			return &abcitypes.ExecTxResult{Code: 92, Log: fmt.Sprintf(
				"reinstate: agent %s is not in memory %s's snapshotted app-v21 electorate",
				agentID[:16], rein.MemoryID)}
		}
		restored, restoreErr := app.badgerStore.ReinstateChallengeV21(rein.MemoryID, string(memory.StatusChallenged))
		if restoreErr != nil {
			return &abcitypes.ExecTxResult{Code: 16, Log: "reinstate: " + restoreErr.Error()}
		}
		app.pendingWrites = append(app.pendingWrites, pendingWrite{
			writeType: "status_update",
			data:      &statusUpdate{MemoryID: rein.MemoryID, Status: memory.StatusCommitted, At: blockTime},
		})
		appendExactReinstateAudit()
		return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf(
			"memory %s app-v21 challenge round %d reinstated → committed by %s",
			rein.MemoryID, restored.Round, agentID[:16])}
	}

	rec, rErr := app.badgerStore.GetChallengeRecord(rein.MemoryID)
	if rErr != nil {
		return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("reinstate: challenge record lookup failed: %v", rErr)}
	}
	if rec == nil {
		return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("reinstate: memory %s is challenged but has no open challenge record", rein.MemoryID)}
	}

	// Authz normally mirrors the challenge verb ladder — reinstatement is a
	// modify verb, so the caller must currently own the memory's domain/ancestor
	// OR hold a live level-3 grant. The original challenger is the deliberate
	// exception: app-v17's state machine promises that they may ALWAYS withdraw
	// their own challenge. Checking current grants before the challenge record
	// made that promise false when their grant expired or was revoked while the
	// dispute was open. The persisted, AppHash-folded ChallengerID is the stable
	// proof of who opened it, so that identity may withdraw even after losing the
	// modify verb; every other caller still passes the current-state ladder.
	if rec.ChallengerID != agentID {
		domain, dErr := app.badgerStore.GetMemoryDomain(rein.MemoryID)
		if dErr != nil {
			return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("reinstate: domain lookup failed: %v", dErr)}
		}
		if domain == "" {
			return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("reinstate: memory %s has no recorded domain; not authorized", rein.MemoryID)}
		}
		if app.postAppV23Rules(height) {
			allowed, denialCode, decisionErr := app.appV23DomainDecision(
				parsedTx, agentCredentialID, domain, store.AppV23VerbModify, height, blockTime,
			)
			if decisionErr != nil {
				return &abcitypes.ExecTxResult{Code: 91, Log: "reinstate: authorization lookup failed"}
			}
			if !allowed && (denialCode == authzdenial.CodeMissingWriteGrant ||
				denialCode == authzdenial.CodeManagerScopeDenied) {
				authorID, authorErr := app.appV27StaticSharedAuthorPrincipal(
					rein.MemoryID, domain, height, blockTime,
				)
				if authorErr != nil {
					return &abcitypes.ExecTxResult{Code: 91, Log: "reinstate: app-v27 author authorization failed"}
				}
				allowed = authorID != "" && authorID == agentID
				if allowed {
					denialCode = ""
				}
			}
			if !allowed {
				if denialCode != "" {
					return appV23Denial(denialCode)
				}
				return appV23ControlDenied()
			}
		} else {
			isAdmin, adErr := app.badgerStore.IsDomainOwnerOrAncestor(domain, agentID)
			if adErr != nil {
				return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("reinstate: domain-owner lookup failed: %v", adErr)}
			}
			hasModify, hErr := app.badgerStore.HasAccessOrAncestor(domain, agentID, 3, blockTime)
			if hErr != nil {
				return &abcitypes.ExecTxResult{Code: 91, Log: fmt.Sprintf("reinstate: access lookup failed: %v", hErr)}
			}
			if !isAdmin && !hasModify {
				return &abcitypes.ExecTxResult{Code: 92, Log: fmt.Sprintf("reinstate: agent %s not authorized to reinstate memory %s (need domain ownership or a level-3 modify grant)", agentID[:16], rein.MemoryID)}
			}
		}
	}

	// Restore: challenged → committed, recovering the real content hash from the
	// challenge record (the authoritative snapshot taken at challenge-execution
	// height), then clear the open-challenge record.
	if err := app.badgerStore.ResolveChallenge(rein.MemoryID, rec.PriorHash, string(memory.StatusCommitted)); err != nil {
		return &abcitypes.ExecTxResult{Code: 16, Log: err.Error()}
	}

	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "status_update",
		data:      &statusUpdate{MemoryID: rein.MemoryID, Status: memory.StatusCommitted, At: blockTime},
	})
	appendExactReinstateAudit()

	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("memory %s reinstated → committed by %s", rein.MemoryID, agentID[:16])}
}

func (app *SageApp) processMemoryCorroborate(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	corrob := parsedTx.MemoryCorroborate
	if corrob == nil {
		return &abcitypes.ExecTxResult{Code: 17, Log: "missing corroborate payload"}
	}

	agentCredentialID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 17, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	if app.postAppV23Rules(height) {
		withinClearance, clearanceErr := app.appV23MemoryWithinClearance(agentCredentialID, corrob.MemoryID)
		if clearanceErr != nil || !withinClearance {
			return appV23ControlDenied()
		}
	}
	agentID, err := app.appV23PrincipalIDForCredential(agentCredentialID, height)
	if err != nil {
		return appV23ControlDenied()
	}

	// app-v10: corroboration integrity guard. Corroboration is the multi-agent
	// trust signal that moves a memory from attributed toward consensus, so it must
	// come from someone OTHER than the author and count at most once per agent.
	// Both checks read BadgerDB only (the memauthor: / corrob: keys), so every
	// replica reaches the same verdict deterministically. Gated post-fork; pre-fork
	// blocks replay byte-identically. Forward-looking: a memory submitted before
	// app-v10 has no memauthor: record (author == ""), so the self-check is skipped
	// for it. The corrob: dedup marker is written in the consensus path (immediate,
	// not buffered) so two same-agent corroborations in ONE block are caught.
	postV10 := app.postAppV10Rules(height)
	recordAppV10Branch(postV10) // both branches counted so the dashboard sees the pre/post split
	if postV10 {
		// The memory must already exist on-chain. memoryID is client-supplied, and
		// without this an attacker corroborates an ID it controls BEFORE submitting
		// it: the author is empty so the self-check is skipped, a corrob: marker is
		// written, then the attacker submits that exact ID and becomes its immutable
		// first-writer author — holding a self-corroboration marker on its own
		// memory and defeating the guard. The check also stops unbounded
		// attacker-chosen corrob: keys (one per tx) from permanently entering the
		// AppHash keyspace. memory:<id> is written by EVERY submit (ungated, pre- or
		// post-fork), so a legitimately submitted memory — including a pre-app-v10
		// one with no memauthor: record — still passes.
		if _, _, gErr := app.badgerStore.GetMemoryHash(corrob.MemoryID); gErr != nil {
			return &abcitypes.ExecTxResult{Code: 17, Log: fmt.Sprintf("corroborate: unknown memory %s", corrob.MemoryID)}
		}
		author, aErr := app.badgerStore.GetMemoryAuthor(corrob.MemoryID)
		if aErr != nil {
			return &abcitypes.ExecTxResult{Code: 17, Log: fmt.Sprintf("corroborate: author lookup failed: %v", aErr)}
		}
		authorPrincipal := ""
		if app.postAppV23Rules(height) {
			authorPrincipal, aErr = app.badgerStore.GetMemoryAuthorPrincipal(corrob.MemoryID)
			if aErr != nil {
				return appV23ControlDenied()
			}
		}
		if author != "" &&
			(author == agentCredentialID || author == agentID ||
				(authorPrincipal != "" && authorPrincipal == agentID)) {
			return &abcitypes.ExecTxResult{Code: 17, Log: fmt.Sprintf("corroborate: agent %s cannot corroborate its own memory %s", agentID[:16], corrob.MemoryID)}
		}
		if app.postAppV21Fork(height) {
			domain, domainErr := app.badgerStore.GetMemoryDomain(corrob.MemoryID)
			if domainErr != nil {
				return &abcitypes.ExecTxResult{Code: 17, Log: fmt.Sprintf("corroborate: domain lookup failed: %v", domainErr)}
			}
			if domain == "" {
				return &abcitypes.ExecTxResult{Code: 17, Log: fmt.Sprintf("corroborate: memory %s has no recorded domain", corrob.MemoryID)}
			}
			if app.postAppV23Rules(height) {
				allowed, _, decisionErr := app.appV23DomainDecision(
					parsedTx, agentCredentialID, domain, store.AppV23VerbRead, height, blockTime,
				)
				if decisionErr != nil || !allowed {
					return appV23ControlDenied()
				}
			} else {
				isOwner, ownerErr := app.badgerStore.IsDomainOwnerOrAncestor(domain, agentID)
				if ownerErr != nil {
					return &abcitypes.ExecTxResult{Code: 17, Log: fmt.Sprintf("corroborate: domain-owner lookup failed: %v", ownerErr)}
				}
				hasRead, accessErr := app.badgerStore.HasAccessOrAncestor(domain, agentID, 1, blockTime)
				if accessErr != nil {
					return &abcitypes.ExecTxResult{Code: 17, Log: fmt.Sprintf("corroborate: access lookup failed: %v", accessErr)}
				}
				if !isOwner && !hasRead {
					return &abcitypes.ExecTxResult{Code: 17, Log: fmt.Sprintf(
						"corroborate: agent %s lacks current read access to memory %s's domain",
						agentID[:16], corrob.MemoryID,
					)}
				}
			}
		}
		// M2: a co-committed memory records only the LOCAL relay submitter in
		// memauthor; its true (co-)authors live in cocommit:coauthors. Extend the
		// self-corroboration guard so no recorded coauthor can corroborate the
		// jointly-authored memory. Non-co-commit memories have no cocommit:coauthors
		// key (no-op — byte-identical replay), and co-commit memories only exist
		// post-app-v15, so the data itself gates this without a separate fork check.
		if caBlob, caErr := app.badgerStore.GetCoCommitCoauthors(corrob.MemoryID); caErr == nil && len(caBlob) > 0 {
			if app.postAppV23Rules(height) {
				isCoauthor, principalErr := app.badgerStore.HasCoCommitPrincipal(corrob.MemoryID, agentID)
				if principalErr != nil {
					return &abcitypes.ExecTxResult{Code: 17, Log: "corroborate: coauthor principal lookup failed"}
				}
				if isCoauthor {
					return &abcitypes.ExecTxResult{Code: 17, Log: fmt.Sprintf("corroborate: agent %s cannot corroborate its own co-authored memory %s", agentID[:16], corrob.MemoryID)}
				}
			}
			if coauthors, decErr := tx.DecodeCoauthorsCanonical(caBlob); decErr == nil {
				for _, c := range coauthors {
					coauthorID := hex.EncodeToString(c.PubKey)
					if coauthorID == agentID || coauthorID == agentCredentialID {
						return &abcitypes.ExecTxResult{Code: 17, Log: fmt.Sprintf("corroborate: agent %s cannot corroborate its own co-authored memory %s", agentID[:16], corrob.MemoryID)}
					}
				}
			}
		}
		already, hErr := app.badgerStore.HasCorroborated(corrob.MemoryID, agentID)
		if hErr != nil {
			return &abcitypes.ExecTxResult{Code: 17, Log: fmt.Sprintf("corroborate: dedup lookup failed: %v", hErr)}
		}
		if already {
			return &abcitypes.ExecTxResult{Code: 17, Log: fmt.Sprintf("corroborate: agent %s already corroborated memory %s", agentID[:16], corrob.MemoryID)}
		}
		if sErr := app.badgerStore.SetCorroborated(corrob.MemoryID, agentID); sErr != nil {
			return &abcitypes.ExecTxResult{Code: 17, Log: fmt.Sprintf("corroborate: badger write error: %v", sErr)}
		}
	}

	// Buffer corroboration write
	corr := &store.Corroboration{
		MemoryID:  corrob.MemoryID,
		AgentID:   agentCredentialID,
		Evidence:  corrob.Evidence,
		CreatedAt: blockTime,
	}
	app.pendingWrites = append(app.pendingWrites, pendingWrite{writeType: "corroborate", data: corr})

	metrics.CorroborationsTotal.Inc()
	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("corroboration for memory %s", corrob.MemoryID)}
}

func (app *SageApp) processAccessRequest(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	req := parsedTx.AccessRequest
	if req == nil {
		return &abcitypes.ExecTxResult{Code: 30, Log: "missing access request payload"}
	}
	if app.postAppV23Rules(height) {
		if err := store.ValidateAppV23DomainName(req.TargetDomain); err != nil {
			return &abcitypes.ExecTxResult{Code: 30, Log: "invalid access request domain: " + err.Error()}
		}
	}

	// Verify agent identity on-chain via embedded Ed25519 proof.
	agentID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 30, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	if isRoot, rootErr := app.appV23IsRootIdentity(agentID, height); rootErr != nil || isRoot {
		return appV23ControlDenied()
	}
	agentID, err = app.appV23PrincipalIDForCredential(agentID, height)
	if err != nil {
		return appV23ControlDenied()
	}

	// Validate level. app-v15 (verb-ladder) raises the requestable cap to 3
	// (=modify) in lockstep with the grant cap. Pre-fork stays byte-identical
	// (reject >2, Code 31, same log) for replay safety.
	if app.postAppV15Rules(height) {
		if req.RequestedLevel < 1 || req.RequestedLevel > 3 {
			return &abcitypes.ExecTxResult{Code: 31, Log: "invalid access level: must be 1 (read), 2 (read+write), or 3 (modify)"}
		}
	} else {
		if req.RequestedLevel < 1 || req.RequestedLevel > 2 {
			return &abcitypes.ExecTxResult{Code: 31, Log: "invalid access level: must be 1 (read) or 2 (read+write)"}
		}
	}

	// Generate deterministic request ID
	h := sha256.Sum256([]byte(fmt.Sprintf("%s:%s:%d", agentID, req.TargetDomain, height)))
	requestID := hex.EncodeToString(h[:16])

	// Store in BadgerDB
	if setErr := app.badgerStore.SetAccessRequest(requestID, agentID, req.TargetDomain, "pending", height); setErr != nil {
		return &abcitypes.ExecTxResult{Code: 32, Log: fmt.Sprintf("badger write error: %v", setErr)}
	}

	// Buffer PostgreSQL write
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "access_request",
		data: &store.AccessRequestEntry{
			RequestID:     requestID,
			RequesterID:   agentID,
			TargetDomain:  req.TargetDomain,
			Justification: req.Justification,
			Status:        "pending",
			CreatedHeight: height,
			CreatedAt:     blockTime,
		},
	})

	app.logger.Info().Str("request_id", requestID).Str("agent", agentID).Str("domain", req.TargetDomain).Msg("access request created")

	return &abcitypes.ExecTxResult{Code: 0, Data: []byte(requestID), Log: fmt.Sprintf("access request %s created", requestID)}
}

func (app *SageApp) processAccessGrant(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	grant := parsedTx.AccessGrant
	if grant == nil {
		return &abcitypes.ExecTxResult{Code: 33, Log: "missing access grant payload"}
	}
	postV23 := app.postAppV23Rules(height)
	validateLevel := func() *abcitypes.ExecTxResult {
		// app-v15 (verb-ladder) raises the grantable cap to 3 (=modify),
		// so the deprecate/supersede verb can be delegated. Pre-fork stays
		// byte-identical (reject >2, Code 35, same log) for replay safety.
		if app.postAppV15Rules(height) {
			if grant.Level < 1 || grant.Level > 3 {
				return &abcitypes.ExecTxResult{Code: 35, Log: "invalid access level: must be 1 (read), 2 (read+write), or 3 (modify)"}
			}
		} else if grant.Level < 1 || grant.Level > 2 {
			return &abcitypes.ExecTxResult{Code: 35, Log: "invalid access level: must be 1 (read) or 2 (read+write)"}
		}
		return nil
	}
	if postV23 {
		// Validate every app-v23 payload invariant before identity/control
		// decisions can reach the ownerless-domain claim path. A rejected tx
		// must not leave a domain, owner self-grant, grantee grant, or pending
		// projection write behind in the scoped FinalizeBlock transaction.
		if err := store.ValidateAppV23DomainName(grant.Domain); err != nil {
			return &abcitypes.ExecTxResult{Code: 33, Log: "invalid grant domain: " + err.Error()}
		}
		if !isCanonicalAgentID(grant.GranteeID) {
			return &abcitypes.ExecTxResult{Code: 33, Log: "invalid grant grantee ID"}
		}
		if levelErr := validateLevel(); levelErr != nil {
			return levelErr
		}
		if grant.ExpiresAt < 0 || (grant.ExpiresAt > 0 && grant.ExpiresAt <= blockTime.Unix()) {
			return &abcitypes.ExecTxResult{Code: 35, Log: "invalid access expiry: must be zero or in the future"}
		}
	}

	// Verify agent identity on-chain via embedded Ed25519 proof.
	granterCredentialID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 33, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	v23Authorized := false
	if postV23 {
		if isRoot, rootErr := app.appV23IsRootIdentity(grant.GranteeID, height); rootErr != nil || isRoot {
			return appV23ControlDenied()
		}
		outcome, denialCode, decisionErr := app.appV23GrantControlDecision(
			granterCredentialID, grant.Domain,
		)
		if decisionErr != nil {
			return appV23ControlDenied()
		}
		if outcome == appV23GrantControlDenied {
			if denialCode != "" {
				return appV23Denial(denialCode)
			}
			return appV23ControlDenied()
		}
		// Claim-and-allow deliberately continues through the historical
		// check-and-set branch below. That branch owns the atomic domain claim,
		// shared-domain rejection, race-loss recheck, owner self-grant, and
		// off-chain mirror writes. Existing-owner/Admin authorization skips it.
		v23Authorized = outcome == appV23GrantControlAllowed
	}
	granterID, err := app.appV23PrincipalIDForCredential(granterCredentialID, height)
	if err != nil {
		return appV23ControlDenied()
	}

	// Authorization: granter must own the domain or be ancestor domain owner.
	// Fork-gated: post-v8.0 relaxes this to mirror processMemorySubmit's
	// auto-register pattern — if the target domain is genuinely unowned
	// (no leaf owner AND no ancestor owner) and not a shared domain, the
	// granter auto-claims ownership and the grant proceeds. Shared domains
	// (general/self/meta/sage-*) are explicitly non-ownable and reject
	// with the distinct Code 50 so callers can tell the two failures
	// apart. Pre-fork blocks replay byte-identical to v7.1.1.
	postFork := app.postV8Fork(height) || app.postAppV8Rules(height)
	recordV8Branch(postFork)
	ownerBindingPresent := grant.ExpectedOwnerID != "" || grant.ExpectedOwnedDomain != ""
	if app.postAppV18Rules(height) && ownerBindingPresent {
		var currentOwner, currentOwnedDomain string
		var resolveErr error
		if postV23 {
			currentOwner, currentOwnedDomain, resolveErr =
				app.badgerStore.ResolveAppV23OwningAncestor(grant.Domain)
		} else {
			currentOwner, currentOwnedDomain, resolveErr =
				app.badgerStore.ResolveOwningAncestor(grant.Domain)
		}
		if resolveErr != nil || grant.ExpectedOwnerID == "" || grant.ExpectedOwnedDomain == "" ||
			grant.ExpectedOwnerID != currentOwner || grant.ExpectedOwnedDomain != currentOwnedDomain {
			return &abcitypes.ExecTxResult{Code: 34, Log: "administrator override rejected: domain ownership changed or was not bound"}
		}
	}
	if postFork && !v23Authorized {
		isOwner, _ := app.badgerStore.IsDomainOwnerOrAncestor(grant.Domain, granterID)
		adminOverride := false
		if app.postAppV18Rules(height) {
			adminOverride = app.isGlobalAdminAgent(granterID, height)
		}
		if !isOwner {
			// Empty-domain guard: must not auto-register the empty string
			// (which would otherwise be flagged as "not shared, no
			// ancestors" and silently captured). Treat as invariant
			// failure with the existing missing-payload code.
			if grant.Domain == "" {
				return &abcitypes.ExecTxResult{Code: 33, Log: "missing grant domain"}
			}
			// Distinguish "no owner anywhere" from "owned by someone
			// else": only the former is eligible for auto-claim.
			// IsDomainOwnerOrAncestor returns false in both cases.
			leafOwner, _ := app.badgerStore.GetDomainOwner(grant.Domain)
			anyAncestorOwned := false
			segs := strings.Split(grant.Domain, ".")
			for i := len(segs) - 1; i >= 1 && !anyAncestorOwned; i-- {
				ancestor := strings.Join(segs[:i], ".")
				if owner, _ := app.badgerStore.GetDomainOwner(ancestor); owner != "" {
					anyAncestorOwned = true
				}
			}
			if leafOwner != "" || anyAncestorOwned {
				if !adminOverride {
					return &abcitypes.ExecTxResult{Code: 34, Log: fmt.Sprintf("access denied: %s is not owner of domain %s", granterID[:16], grant.Domain)}
				}
				if !ownerBindingPresent {
					return &abcitypes.ExecTxResult{Code: 34, Log: "administrator override rejected: domain ownership changed or was not bound"}
				}
				// Owned domain + app-v18 global admin: bypass ownership for this
				// grant only. Ownership itself remains unchanged.
			} else {
				// Unowned. Shared domains are never auto-registered —
				// granting on them is a category error, reject explicitly.
				if app.isSharedDomain(grant.Domain, height) {
					return &abcitypes.ExecTxResult{Code: 50, Log: fmt.Sprintf("shared domain not ownable: %s", grant.Domain)}
				}
				granterCapabilities, capabilityErr := app.agentCapabilitiesAt(granterID, height)
				if capabilityErr != nil {
					return &abcitypes.ExecTxResult{Code: 34, Log: "access denied: " + capabilityErr.Error()}
				}
				if granterCapabilities.Has(store.AgentCapabilityDenyDomainClaim) {
					return &abcitypes.ExecTxResult{Code: 34, Log: fmt.Sprintf("access denied: agent %s cannot claim unowned domain %s", granterID[:16], grant.Domain)}
				}
				// Auto-register the granter as owner of this unowned,
				// non-shared domain. Mirrors processMemorySubmit's
				// auto-register branch exactly — same pendingWrites shape,
				// same idempotent owner self-grant.
				regErr := app.badgerStore.RegisterDomain(grant.Domain, granterID, "", height)
				if regErr != nil && !errors.Is(regErr, store.ErrDomainAlreadyRegistered) {
					app.logger.Error().Err(regErr).Str("domain", grant.Domain).Msg("auto-register on grant failed")
					return &abcitypes.ExecTxResult{Code: 34, Log: "auto-register failed"}
				}
				if errors.Is(regErr, store.ErrDomainAlreadyRegistered) {
					// Same-block race: another tx registered the domain
					// between our GetDomainOwner check and the RegisterDomain
					// check-and-set. processMemorySubmit can swallow this
					// because submits don't depend on the writer owning the
					// domain — the next-block access check covers it. Grants
					// DO depend on ownership, so we must re-check and reject
					// the loser. No pendingWrites are appended on the loser
					// path, mirroring TestAutoRegisterRaceLoss_NoSpuriousMirrorWrites.
					if owner, _ := app.badgerStore.GetDomainOwner(grant.Domain); owner != granterID {
						return &abcitypes.ExecTxResult{Code: 34, Log: fmt.Sprintf("access denied: %s lost auto-register race for domain %s", granterID[:16], grant.Domain)}
					}
				} else {
					// First-write success. Mirror the auto-register to the
					// off-chain accessStore so the mirror stays in sync from
					// the moment the domain is created (v7.5.4 invariant).
					app.logger.Info().Str("domain", grant.Domain).Str("owner", granterID[:16]).Msg("auto-registered domain on first access grant")
					app.pendingWrites = append(app.pendingWrites, pendingWrite{
						writeType: "domain_register",
						data: &store.DomainEntry{
							DomainName:    grant.Domain,
							OwnerAgentID:  granterID,
							CreatedHeight: height,
							CreatedAt:     blockTime,
						},
					})
					// Owner self-grant (level 2). Idempotent — if the grantee
					// below happens to be the granter itself, the outer
					// SetAccessGrant call is a no-op overwrite at the same
					// level. Mirrors processMemorySubmit.
					if grantErr := app.badgerStore.SetAccessGrant(grant.Domain, granterID, 2, 0, granterID); grantErr != nil {
						app.logger.Error().Err(grantErr).Str("domain", grant.Domain).Msg("failed to auto-grant owner access on grant path")
					} else {
						app.pendingWrites = append(app.pendingWrites, pendingWrite{
							writeType: "access_grant",
							data: &store.AccessGrantEntry{
								Domain:        grant.Domain,
								GranteeID:     granterID,
								GranterID:     granterID,
								Level:         2,
								CreatedHeight: height,
								CreatedAt:     blockTime,
							},
						})
					}
				}
			}
			// Fall through to level validation + the grantee's SetAccessGrant below.
		}
	} else if !v23Authorized {
		// Pre-fork (v7.1.1-byte-identical): strict ownership check.
		isOwner, err := app.badgerStore.IsDomainOwnerOrAncestor(grant.Domain, granterID)
		if err != nil || !isOwner {
			return &abcitypes.ExecTxResult{Code: 34, Log: fmt.Sprintf("access denied: %s is not owner of domain %s", granterID[:16], grant.Domain)}
		}
	}

	// App-v23 validated before the ownerless-domain claim branch. Preserve the
	// historical authorization-before-level ordering at older heights.
	if !postV23 {
		if levelErr := validateLevel(); levelErr != nil {
			return levelErr
		}
	}

	// Write grant to BadgerDB
	if setErr := app.badgerStore.SetAccessGrant(grant.Domain, grant.GranteeID, grant.Level, grant.ExpiresAt, granterID); setErr != nil {
		return &abcitypes.ExecTxResult{Code: 36, Log: fmt.Sprintf("badger write error: %v", setErr)}
	}

	// Update access request status if request_id provided
	if grant.RequestID != "" {
		if updateErr := app.badgerStore.UpdateAccessRequestStatus(grant.RequestID, "granted"); updateErr != nil {
			app.logger.Warn().Err(updateErr).Str("request_id", grant.RequestID).Msg("failed to update access request status")
		}
		app.pendingWrites = append(app.pendingWrites, pendingWrite{
			writeType: "access_request_status",
			data: &accessRequestStatusUpdate{
				RequestID: grant.RequestID,
				Status:    "granted",
				Height:    height,
			},
		})
	}

	// Buffer PostgreSQL write
	var expiresAt *time.Time
	if grant.ExpiresAt > 0 {
		t := time.Unix(grant.ExpiresAt, 0)
		expiresAt = &t
	}
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "access_grant",
		data: &store.AccessGrantEntry{
			Domain:        grant.Domain,
			GranteeID:     grant.GranteeID,
			GranterID:     granterID,
			Level:         grant.Level,
			ExpiresAt:     expiresAt,
			CreatedHeight: height,
			CreatedAt:     blockTime,
		},
	})

	app.logger.Info().Str("granter", shortConsensusID(granterID)).Str("grantee", shortConsensusID(grant.GranteeID)).Str("domain", grant.Domain).Uint8("level", grant.Level).Msg("access granted")

	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("access granted to %s for domain %s", shortConsensusID(grant.GranteeID), grant.Domain)}
}

func (app *SageApp) processAccessRevoke(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	revoke := parsedTx.AccessRevoke
	if revoke == nil {
		return &abcitypes.ExecTxResult{Code: 37, Log: "missing access revoke payload"}
	}
	if app.postAppV23Rules(height) {
		// Validate both delimiter-separated grant-key components before the
		// authorization check. Otherwise an owner of "foo" could revoke
		// grant:foo:bar:<victim> by supplying grantee "bar:<victim>".
		if err := store.ValidateAppV23DomainName(revoke.Domain); err != nil {
			return &abcitypes.ExecTxResult{Code: 37, Log: "invalid revoke domain: " + err.Error()}
		}
		if !isCanonicalAgentID(revoke.GranteeID) {
			return &abcitypes.ExecTxResult{Code: 37, Log: "invalid revoke grantee ID"}
		}
	}

	// Verify agent identity on-chain via embedded Ed25519 proof.
	revokerCredentialID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 37, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	v23Authorized := false
	if app.postAppV23Rules(height) {
		if isRoot, rootErr := app.appV23IsRootIdentity(revoke.GranteeID, height); rootErr != nil || isRoot {
			return appV23ControlDenied()
		}
		outcome, denialCode, decisionErr := app.appV23GrantControlDecision(revokerCredentialID, revoke.Domain)
		if decisionErr != nil {
			return appV23ControlDenied()
		}
		if outcome != appV23GrantControlAllowed {
			if denialCode != "" {
				return appV23Denial(denialCode)
			}
			return appV23ControlDenied()
		}
		v23Authorized = true
	}
	revokerID, err := app.appV23PrincipalIDForCredential(revokerCredentialID, height)
	if err != nil {
		return appV23ControlDenied()
	}

	// Authorization: revoker must own the domain or ancestor. app-v18 adds an
	// explicit global-admin override, matching the grant path while preserving
	// every pre-v18 block byte-for-byte.
	ownerBindingPresent := revoke.ExpectedOwnerID != "" || revoke.ExpectedOwnedDomain != ""
	if app.postAppV18Rules(height) && ownerBindingPresent {
		var currentOwner, currentOwnedDomain string
		var resolveErr error
		if app.postAppV23Rules(height) {
			currentOwner, currentOwnedDomain, resolveErr =
				app.badgerStore.ResolveAppV23OwningAncestor(revoke.Domain)
		} else {
			currentOwner, currentOwnedDomain, resolveErr =
				app.badgerStore.ResolveOwningAncestor(revoke.Domain)
		}
		if resolveErr != nil || revoke.ExpectedOwnerID == "" || revoke.ExpectedOwnedDomain == "" ||
			revoke.ExpectedOwnerID != currentOwner || revoke.ExpectedOwnedDomain != currentOwnedDomain {
			return &abcitypes.ExecTxResult{Code: 38, Log: "administrator override rejected: domain ownership changed or was not bound"}
		}
	}
	if !v23Authorized {
		isOwner, err := app.badgerStore.IsDomainOwnerOrAncestor(revoke.Domain, revokerID)
		adminOverride := false
		if app.postAppV18Rules(height) {
			adminOverride = app.isGlobalAdminAgent(revokerID, height)
		}
		if err != nil || (!isOwner && !adminOverride) {
			return &abcitypes.ExecTxResult{Code: 38, Log: fmt.Sprintf("access denied: %s is not owner of domain %s", revokerID[:16], revoke.Domain)}
		}
		if !isOwner && adminOverride && !ownerBindingPresent {
			return &abcitypes.ExecTxResult{Code: 38, Log: "administrator override rejected: domain ownership changed or was not bound"}
		}
	}

	// Delete grant from BadgerDB
	if delErr := app.badgerStore.DeleteAccessGrant(revoke.Domain, revoke.GranteeID); delErr != nil {
		return &abcitypes.ExecTxResult{Code: 39, Log: fmt.Sprintf("badger write error: %v", delErr)}
	}

	// Buffer PostgreSQL write
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "access_revoke",
		data: &accessRevokeData{
			Domain:    revoke.Domain,
			GranteeID: revoke.GranteeID,
			Height:    height,
		},
	})

	app.logger.Info().Str("revoker", shortConsensusID(revokerID)).Str("grantee", shortConsensusID(revoke.GranteeID)).Str("domain", revoke.Domain).Msg("access revoked")

	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("access revoked for %s on domain %s", shortConsensusID(revoke.GranteeID), revoke.Domain)}
}

func (app *SageApp) processAccessQuery(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	// app-v15: quarantine the on-chain similarity query. It reads app.offchainStore
	// (per-node SQLite; embeddings are staged divergently via SuppCache, so replicas
	// hold NULL and are excluded, and the cosine ranking is a non-stable sort) and
	// folds the result into ExecTxResult.Data — which CometBFT hashes into
	// LastResultsHash → the block header. Different validators therefore return
	// different Data → header/AppHash divergence → BFT halt. On-chain similarity
	// search over per-node vector state can NEVER be deterministic, so post-fork this
	// tx type is a deterministic reject (identical Code 10, empty Data on every node);
	// the real use case is served off the consensus path by the REST query endpoints.
	// Gated on postAppV15Rules for skip-ahead safety; collapses to a no-op on every
	// existing chain (appV15AppliedHeight==0), so pre-activation replay is
	// byte-identical. Mirrors the app-v11 disable of the analogous bootstrapAdminFromSQL
	// per-node read. The reject returns BEFORE any offchainStore read or state effect.
	postV15 := app.postAppV15Rules(height)
	recordAppV15Branch(postV15)
	if postV15 {
		return &abcitypes.ExecTxResult{Code: 10, Log: "access_query disabled on-chain (non-deterministic per-node read); use the REST similarity endpoints"}
	}
	query := parsedTx.AccessQuery
	if query == nil {
		return &abcitypes.ExecTxResult{Code: 40, Log: "missing access query payload"}
	}

	agentID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 40, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}

	// Multi-org access gate: checks direct grants, org membership, clearance, federation
	hasAccess, err := app.badgerStore.HasAccessMultiOrgWithFederationPolicy(
		query.Domain, agentID, 0, blockTime,
		app.postV8Fork(height), app.postAppV22Rules(height),
	)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 41, Log: fmt.Sprintf("access check error: %v", err)}
	}
	if !hasAccess {
		return &abcitypes.ExecTxResult{Code: 20, Log: "access denied"}
	}

	// Query PostgreSQL for matching memories
	topK := int(query.TopK)
	if topK <= 0 {
		topK = 10
	}

	opts := store.QueryOptions{
		DomainTag:    query.Domain,
		StatusFilter: "committed",
		TopK:         topK,
	}

	ctx := context.Background()
	records, err := app.offchainStore.QuerySimilar(ctx, query.Embedding, opts)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 42, Log: fmt.Sprintf("query error: %v", err)}
	}

	// Return content hashes (not full content)
	memoryIDs := make([]string, 0, len(records))
	for _, r := range records {
		memoryIDs = append(memoryIDs, r.MemoryID)
	}

	// Write audit log
	if logErr := app.badgerStore.AppendAccessLog(height, agentID, query.Domain, "query"); logErr != nil {
		app.logger.Error().Err(logErr).Msg("failed to write access log")
	}

	// Buffer audit log to PostgreSQL
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "access_log",
		data: &store.AccessLogEntry{
			AgentID:     agentID,
			Domain:      query.Domain,
			Action:      "query",
			MemoryIDs:   memoryIDs,
			BlockHeight: height,
			CreatedAt:   blockTime,
		},
	})

	// Encode memory IDs as response data (JSON)
	responseData, _ := json.Marshal(memoryIDs)

	return &abcitypes.ExecTxResult{Code: 0, Data: responseData, Log: fmt.Sprintf("query returned %d memories", len(memoryIDs))}
}

func (app *SageApp) processDomainRegister(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	reg := parsedTx.DomainRegister
	if reg == nil {
		return &abcitypes.ExecTxResult{Code: 43, Log: "missing domain register payload"}
	}
	if app.postAppV23Rules(height) {
		if err := store.ValidateAppV23DomainName(reg.DomainName); err != nil {
			return &abcitypes.ExecTxResult{Code: 43, Log: "invalid domain name: " + err.Error()}
		}
		if reg.ParentDomain != "" {
			if err := store.ValidateAppV23DomainName(reg.ParentDomain); err != nil {
				return &abcitypes.ExecTxResult{Code: 43, Log: "invalid parent domain: " + err.Error()}
			}
		}
	}

	// Verify agent identity on-chain via embedded Ed25519 proof.
	credentialID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 40, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	// Shared domains have no effective owner. Reject explicit registration at
	// the same fork boundary as shared-domain grant rejection; otherwise a
	// caller can receive a successful registration and an owned-domain index
	// entry that confer no authority because every authorization resolver
	// correctly treats the shared name as ownerless.
	postSharedDomainRules := app.postV8Fork(height) || app.postAppV8Rules(height)
	if postSharedDomainRules && app.isSharedDomain(reg.DomainName, height) {
		return &abcitypes.ExecTxResult{Code: 50, Log: fmt.Sprintf("shared domain not ownable: %s", reg.DomainName)}
	}
	if app.postAppV23Rules(height) {
		allowed, denialCode, decisionErr := app.appV23DomainDecision(
			parsedTx, credentialID, reg.DomainName, store.AppV23VerbWrite, height, blockTime,
		)
		if decisionErr != nil {
			return appV23ControlDenied()
		}
		if !allowed {
			if denialCode != "" {
				return appV23Denial(denialCode)
			}
			return appV23ControlDenied()
		}
	}
	ownerCapabilities, capabilityErr := app.agentCapabilitiesAt(credentialID, height)
	if capabilityErr != nil {
		return &abcitypes.ExecTxResult{Code: 45, Log: "access denied: " + capabilityErr.Error()}
	}
	if ownerCapabilities.Has(store.AgentCapabilityDenyDomainClaim) {
		return &abcitypes.ExecTxResult{Code: 45, Log: fmt.Sprintf("access denied: agent %s cannot register domains", credentialID[:16])}
	}
	ownerID, err := app.appV23PrincipalIDForCredential(credentialID, height)
	if err != nil {
		return appV23ControlDenied()
	}

	// Check domain doesn't already exist
	existingOwner, err := app.badgerStore.GetDomainOwner(reg.DomainName)
	if err == nil && existingOwner != "" {
		return &abcitypes.ExecTxResult{Code: 44, Log: fmt.Sprintf("domain %s already exists", reg.DomainName)}
	}

	// If parent domain specified, verify registrant owns parent
	if reg.ParentDomain != "" {
		var isOwner bool
		var parentErr error
		if app.postAppV23Rules(height) {
			parentOwner, _, resolveErr :=
				app.badgerStore.ResolveAppV23OwningAncestor(reg.ParentDomain)
			parentErr = resolveErr
			isOwner = parentOwner == ownerID
		} else {
			isOwner, parentErr =
				app.badgerStore.IsDomainOwnerOrAncestor(reg.ParentDomain, ownerID)
		}
		if parentErr != nil || !isOwner {
			return &abcitypes.ExecTxResult{Code: 45, Log: fmt.Sprintf("access denied: %s does not own parent domain %s", ownerID[:16], reg.ParentDomain)}
		}
	}

	// Write to BadgerDB
	if regErr := app.badgerStore.RegisterDomain(reg.DomainName, ownerID, reg.ParentDomain, height); regErr != nil {
		return &abcitypes.ExecTxResult{Code: 46, Log: fmt.Sprintf("badger write error: %v", regErr)}
	}

	// Buffer PostgreSQL write
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "domain_register",
		data: &store.DomainEntry{
			DomainName:    reg.DomainName,
			OwnerAgentID:  ownerID,
			ParentDomain:  reg.ParentDomain,
			Description:   reg.Description,
			CreatedHeight: height,
			CreatedAt:     blockTime,
		},
	})

	app.logger.Info().Str("domain", reg.DomainName).Str("owner", ownerID[:16]).Msg("domain registered")

	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("domain %s registered", reg.DomainName)}
}

// isOrgAdmin checks if an agent is an admin of the given organization.
func (app *SageApp) isOrgAdmin(orgID, agentID string) bool {
	_, role, err := app.badgerStore.GetMemberClearance(orgID, agentID)
	return err == nil && role == "admin"
}

// verifyAgentIdentity extracts and verifies the agent's Ed25519 identity proof
// embedded in the transaction. Returns the verified agent ID (hex pubkey) or error.
// This is the critical on-chain identity verification — ABCI trusts NO payload fields
// for agent identity. The agent's original Ed25519 signature is re-verified here.
func verifyAgentIdentity(parsedTx *tx.ParsedTx) (string, error) {
	if len(parsedTx.AgentPubKey) == 0 || len(parsedTx.AgentSig) == 0 || len(parsedTx.AgentBodyHash) == 0 {
		return "", fmt.Errorf("no agent identity proof in transaction")
	}
	return auth.VerifyAgentProof(parsedTx.AgentPubKey, parsedTx.AgentSig, parsedTx.AgentBodyHash, parsedTx.AgentTimestamp, parsedTx.AgentNonce)
}

// verifyCurrentAgentIdentity authenticates and returns the credential identity.
// It deliberately does not collapse a rotated Root credential into Root's
// principal ID: app-v23 authorization must retain credential provenance so the
// old principal-shaped credential cannot masquerade as the current Root.
func (app *SageApp) verifyCurrentAgentIdentity(parsedTx *tx.ParsedTx, height int64) (string, error) {
	credentialID, err := verifyAgentIdentity(parsedTx)
	if err != nil || !app.postAppV23Rules(height) {
		return credentialID, err
	}
	root, err := app.badgerStore.GetAppV23Root()
	if err != nil {
		return "", fmt.Errorf("read app-v23 root identity: %w", err)
	}
	if root == nil {
		return "", errors.New("app-v23 root identity is unavailable")
	}
	if credentialID == root.CredentialID {
		return credentialID, nil
	}
	wasRoot, markerErr := app.badgerStore.IsAppV23RootCredential(credentialID)
	if markerErr != nil {
		return "", fmt.Errorf("read app-v23 root credential history: %w", markerErr)
	}
	if wasRoot {
		return "", store.ErrAppV23NeedsApproval
	}
	return credentialID, nil
}

// appV23PrincipalIDForCredential resolves the identity used in business state
// after the credential has already been authenticated and authorized. Root
// ownership, roles, and grants remain bound to the immutable PrincipalID across
// tx39; newly created memory provenance retains the exact current credential.
// Ordinary agents are already their own principal.
func (app *SageApp) appV23PrincipalIDForCredential(credentialID string, height int64) (string, error) {
	if !app.postAppV23Rules(height) {
		return credentialID, nil
	}
	root, err := app.badgerStore.GetAppV23Root()
	if err != nil {
		return "", fmt.Errorf("read app-v23 root identity: %w", err)
	}
	if root == nil {
		return "", errors.New("app-v23 root identity is unavailable")
	}
	if credentialID == root.CredentialID {
		return root.PrincipalID, nil
	}
	wasRoot, markerErr := app.badgerStore.IsAppV23RootCredential(credentialID)
	if markerErr != nil {
		return "", fmt.Errorf("read app-v23 root credential history: %w", markerErr)
	}
	if wasRoot {
		return "", store.ErrAppV23NeedsApproval
	}
	return credentialID, nil
}

// appV23IsRootIdentity reports whether id is the immutable Root principal or
// any credential generation that has ever represented it. Generic lifecycle
// transactions must treat every such ID as permanently reserved; tx39 is the
// only operation allowed to advance Root authority.
func (app *SageApp) appV23IsRootIdentity(id string, height int64) (bool, error) {
	if !app.postAppV23Rules(height) {
		return false, nil
	}
	return app.badgerStore.IsAppV23RootCredential(id)
}

func (app *SageApp) processOrgRegister(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	reg := parsedTx.OrgRegister
	if reg == nil {
		return &abcitypes.ExecTxResult{Code: 50, Log: "missing org register payload"}
	}

	// Verify agent identity on-chain via embedded Ed25519 proof.
	adminID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 50, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	rootAdmin, rootErr := app.appV23IsRootIdentity(adminID, height)
	if rootErr != nil {
		return appV23ControlDenied()
	}
	if app.postAppV22Rules(height) && !app.isGlobalAdminAgent(adminID, height) {
		return &abcitypes.ExecTxResult{Code: 50, Log: "access denied: app-v22 organization registration requires a global administrator"}
	}
	adminID, err = app.appV23PrincipalIDForCredential(adminID, height)
	if err != nil {
		return appV23ControlDenied()
	}

	// Generate deterministic org ID if not provided
	orgID := reg.OrgID
	if orgID == "" {
		h := sha256.Sum256([]byte(fmt.Sprintf("%s:%s:%d", adminID, reg.Name, height)))
		orgID = hex.EncodeToString(h[:16])
	}

	// Check org doesn't already exist
	_, _, getErr := app.badgerStore.GetOrg(orgID)
	if getErr == nil {
		return &abcitypes.ExecTxResult{Code: 51, Log: fmt.Sprintf("org %s already exists", orgID)}
	}

	// Register org on-chain
	if regErr := app.badgerStore.RegisterOrg(orgID, reg.Name, reg.Description, adminID, height); regErr != nil {
		return &abcitypes.ExecTxResult{Code: 52, Log: fmt.Sprintf("badger write error: %v", regErr)}
	}

	// Ordinary Admins retain the legacy admin-member projection. CEREBRUM Root
	// may create and govern the organization through its immutable authority
	// principal, but it is never materialized as an ordinary org member.
	if !rootAdmin {
		if addErr := app.badgerStore.AddOrgMember(orgID, adminID, uint8(tx.ClearanceTopSecret), "admin", height); addErr != nil {
			app.logger.Error().Err(addErr).Msg("failed to add admin as org member")
		}
	}

	// Buffer PostgreSQL writes
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "org_register",
		data: &store.OrgEntry{
			OrgID: orgID, Name: reg.Name, Description: reg.Description,
			AdminAgentID: adminID, CreatedHeight: height, CreatedAt: blockTime,
		},
	})
	if !rootAdmin {
		app.pendingWrites = append(app.pendingWrites, pendingWrite{
			writeType: "org_member",
			data: &store.OrgMemberEntry{
				OrgID: orgID, AgentID: adminID, Clearance: store.ClearanceTopSecret,
				Role: "admin", CreatedHeight: height, CreatedAt: blockTime,
			},
		})
	}

	app.logger.Info().Str("org_id", orgID).Str("name", reg.Name).Str("admin", adminID[:16]).Msg("organization registered")

	return &abcitypes.ExecTxResult{Code: 0, Data: []byte(orgID), Log: fmt.Sprintf("org %s registered", orgID)}
}

func (app *SageApp) processOrgAddMember(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	add := parsedTx.OrgAddMember
	if add == nil {
		return &abcitypes.ExecTxResult{Code: 53, Log: "missing org add member payload"}
	}

	// Verify agent identity on-chain — only org admins can add members.
	senderID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 54, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	postAppV22 := app.postAppV22Rules(height)
	globalAdmin := postAppV22 && app.isGlobalAdminAgent(senderID, height)
	if postAppV22 && !globalAdmin {
		return &abcitypes.ExecTxResult{Code: 54, Log: "access denied: app-v22 organization membership changes require a global administrator"}
	}
	if postAppV22 {
		if _, _, orgErr := app.badgerStore.GetOrg(add.OrgID); orgErr != nil {
			return &abcitypes.ExecTxResult{Code: 54, Log: fmt.Sprintf("org %s not found", add.OrgID)}
		}
		if isRoot, rootErr := app.appV23IsRootIdentity(add.AgentID, height); rootErr != nil || isRoot {
			return appV23ControlDenied()
		}
		if !isCanonicalAgentID(add.AgentID) || !app.badgerStore.IsAgentRegistered(add.AgentID) {
			return &abcitypes.ExecTxResult{Code: 54, Log: "invalid or unregistered target agent ID"}
		}
	}
	if !globalAdmin && !app.isOrgAdmin(add.OrgID, senderID) {
		return &abcitypes.ExecTxResult{Code: 54, Log: fmt.Sprintf("access denied: %s is not admin of org %s", shortConsensusID(senderID), add.OrgID)}
	}

	// Validate clearance level (0-4)
	if uint8(add.Clearance) > 4 {
		return &abcitypes.ExecTxResult{Code: 55, Log: "invalid clearance level: must be 0-4"}
	}

	// Add member on-chain
	if addErr := app.badgerStore.AddOrgMember(add.OrgID, add.AgentID, uint8(add.Clearance), add.Role, height); addErr != nil {
		return &abcitypes.ExecTxResult{Code: 55, Log: fmt.Sprintf("badger write error: %v", addErr)}
	}

	// Buffer PostgreSQL write
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "org_member",
		data: &store.OrgMemberEntry{
			OrgID: add.OrgID, AgentID: add.AgentID, Clearance: store.ClearanceLevel(add.Clearance),
			Role: add.Role, CreatedHeight: height, CreatedAt: blockTime,
		},
	})

	app.logger.Info().Str("org_id", add.OrgID).Str("agent", shortConsensusID(add.AgentID)).Str("role", add.Role).Msg("member added to org")

	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("member %s added to org %s", shortConsensusID(add.AgentID), add.OrgID)}
}

func (app *SageApp) processOrgRemoveMember(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	rem := parsedTx.OrgRemoveMember
	if rem == nil {
		return &abcitypes.ExecTxResult{Code: 56, Log: "missing org remove member payload"}
	}

	// Verify agent identity on-chain — only org admins can remove members.
	senderID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 57, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	postAppV22 := app.postAppV22Rules(height)
	globalAdmin := postAppV22 && app.isGlobalAdminAgent(senderID, height)
	if postAppV22 && !globalAdmin {
		return &abcitypes.ExecTxResult{Code: 57, Log: "access denied: app-v22 organization membership changes require a global administrator"}
	}
	if postAppV22 {
		if _, _, orgErr := app.badgerStore.GetOrg(rem.OrgID); orgErr != nil {
			return &abcitypes.ExecTxResult{Code: 57, Log: fmt.Sprintf("org %s not found", rem.OrgID)}
		}
		if isRoot, rootErr := app.appV23IsRootIdentity(rem.AgentID, height); rootErr != nil || isRoot {
			return appV23ControlDenied()
		}
	}
	if !globalAdmin && !app.isOrgAdmin(rem.OrgID, senderID) {
		return &abcitypes.ExecTxResult{Code: 57, Log: fmt.Sprintf("access denied: %s is not admin of org %s", shortConsensusID(senderID), rem.OrgID)}
	}

	// Remove member on-chain
	if remErr := app.badgerStore.RemoveOrgMember(rem.OrgID, rem.AgentID); remErr != nil {
		return &abcitypes.ExecTxResult{Code: 57, Log: fmt.Sprintf("badger write error: %v", remErr)}
	}

	// Buffer PostgreSQL write
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "org_member_remove",
		data: &orgMemberRemoveData{
			OrgID: rem.OrgID, AgentID: rem.AgentID, Height: height,
		},
	})

	app.logger.Info().Str("org_id", rem.OrgID).Str("agent", shortConsensusID(rem.AgentID)).Msg("member removed from org")

	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("member %s removed from org %s", shortConsensusID(rem.AgentID), rem.OrgID)}
}

func (app *SageApp) processOrgSetClearance(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	sc := parsedTx.OrgSetClearance
	if sc == nil {
		return &abcitypes.ExecTxResult{Code: 58, Log: "missing org set clearance payload"}
	}

	// Verify agent identity on-chain — only org admins can change clearances.
	senderID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 59, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	postAppV22 := app.postAppV22Rules(height)
	globalAdmin := postAppV22 && app.isGlobalAdminAgent(senderID, height)
	if postAppV22 && !globalAdmin {
		return &abcitypes.ExecTxResult{Code: 59, Log: "access denied: app-v22 organization clearance changes require a global administrator"}
	}
	if postAppV22 {
		if _, _, orgErr := app.badgerStore.GetOrg(sc.OrgID); orgErr != nil {
			return &abcitypes.ExecTxResult{Code: 59, Log: fmt.Sprintf("org %s not found", sc.OrgID)}
		}
		if isRoot, rootErr := app.appV23IsRootIdentity(sc.AgentID, height); rootErr != nil || isRoot {
			return appV23ControlDenied()
		}
		if !isCanonicalAgentID(sc.AgentID) || !app.badgerStore.IsAgentRegistered(sc.AgentID) {
			return &abcitypes.ExecTxResult{Code: 59, Log: "invalid or unregistered target agent ID"}
		}
	}
	if !globalAdmin && !app.isOrgAdmin(sc.OrgID, senderID) {
		return &abcitypes.ExecTxResult{Code: 59, Log: fmt.Sprintf("access denied: %s is not admin of org %s", shortConsensusID(senderID), sc.OrgID)}
	}

	// Validate clearance level (0-4)
	if uint8(sc.Clearance) > 4 {
		return &abcitypes.ExecTxResult{Code: 59, Log: "invalid clearance level: must be 0-4"}
	}

	// Update clearance on-chain
	if setErr := app.badgerStore.SetMemberClearance(sc.OrgID, sc.AgentID, uint8(sc.Clearance)); setErr != nil {
		return &abcitypes.ExecTxResult{Code: 59, Log: fmt.Sprintf("badger write error: %v", setErr)}
	}

	// Buffer PostgreSQL write
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "org_member_clearance",
		data: &orgClearanceData{
			OrgID: sc.OrgID, AgentID: sc.AgentID, Clearance: store.ClearanceLevel(sc.Clearance),
		},
	})

	app.logger.Info().Str("org_id", sc.OrgID).Str("agent", shortConsensusID(sc.AgentID)).Uint8("clearance", uint8(sc.Clearance)).Msg("member clearance updated")

	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("clearance set for %s in org %s", shortConsensusID(sc.AgentID), sc.OrgID)}
}

func (app *SageApp) processFederationPropose(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	prop := parsedTx.FederationPropose
	if prop == nil {
		return &abcitypes.ExecTxResult{Code: 60, Log: "missing federation propose payload"}
	}

	// Verify agent identity on-chain — only org admins can propose federations.
	senderID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 61, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	postAppV22 := app.postAppV22Rules(height)
	globalAdmin := postAppV22 && app.isGlobalAdminAgent(senderID, height)
	if postAppV22 && !globalAdmin {
		return &abcitypes.ExecTxResult{Code: 61, Log: "access denied: app-v22 federation changes require a global administrator"}
	}
	// App-v22 tightened federation terms. Do not retroactively apply these
	// rejects to historical proposals during replay.
	if postAppV22 {
		if uint8(prop.MaxClearance) > uint8(tx.ClearanceTopSecret) {
			return &abcitypes.ExecTxResult{Code: 61, Log: "invalid max clearance: must be 0-4"}
		}
		if prop.ExpiresAt < 0 || (prop.ExpiresAt > 0 && prop.ExpiresAt <= blockTime.Unix()) {
			return &abcitypes.ExecTxResult{Code: 61, Log: "invalid federation expiry: must be zero or in the future"}
		}
	}

	// Verify the sender is a member of the proposer org and is its admin.
	// Multi-org members can act as admin in any org they belong to.
	v23AdminBypass := globalAdmin && app.postAppV23Rules(height)
	if !v23AdminBypass {
		memberOf, memberErr := app.badgerStore.IsAgentInOrg(senderID, prop.ProposerOrgID)
		if memberErr != nil || !memberOf {
			return &abcitypes.ExecTxResult{Code: 61, Log: fmt.Sprintf("agent %s is not a member of proposer org %s", senderID[:16], prop.ProposerOrgID)}
		}
		if !globalAdmin && !app.isOrgAdmin(prop.ProposerOrgID, senderID) {
			return &abcitypes.ExecTxResult{Code: 61, Log: fmt.Sprintf("access denied: %s is not admin of org %s", senderID[:16], prop.ProposerOrgID)}
		}
	}

	// Generate deterministic federation ID
	h := sha256.Sum256([]byte(fmt.Sprintf("%s:%s:%d", prop.ProposerOrgID, prop.TargetOrgID, height)))
	fedID := hex.EncodeToString(h[:16])

	// Store federation as proposed (pass AllowedDepts via variadic arg)
	if setErr := app.badgerStore.SetFederation(fedID, prop.ProposerOrgID, prop.TargetOrgID,
		prop.AllowedDomains, uint8(prop.MaxClearance), prop.ExpiresAt, prop.RequiresApproval, "proposed", prop.AllowedDepts); setErr != nil {
		return &abcitypes.ExecTxResult{Code: 62, Log: fmt.Sprintf("badger write error: %v", setErr)}
	}

	// Buffer PostgreSQL write
	var expiresAt *time.Time
	if prop.ExpiresAt > 0 {
		t := time.Unix(prop.ExpiresAt, 0)
		expiresAt = &t
	}
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "federation",
		data: &store.FederationEntry{
			FederationID: fedID, ProposerOrgID: prop.ProposerOrgID, TargetOrgID: prop.TargetOrgID,
			AllowedDomains: prop.AllowedDomains, AllowedDepts: prop.AllowedDepts,
			MaxClearance: store.ClearanceLevel(prop.MaxClearance),
			ExpiresAt:    expiresAt, RequiresApproval: prop.RequiresApproval,
			Status: "proposed", CreatedHeight: height, CreatedAt: blockTime,
		},
	})

	app.logger.Info().Str("federation_id", fedID).Str("proposer", shortConsensusID(prop.ProposerOrgID)).Str("target", shortConsensusID(prop.TargetOrgID)).Msg("federation proposed")

	return &abcitypes.ExecTxResult{Code: 0, Data: []byte(fedID), Log: fmt.Sprintf("federation %s proposed", fedID)}
}

func (app *SageApp) processFederationApprove(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	approve := parsedTx.FederationApprove
	if approve == nil {
		return &abcitypes.ExecTxResult{Code: 63, Log: "missing federation approve payload"}
	}

	// Verify agent identity on-chain.
	senderID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 64, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	postAppV22 := app.postAppV22Rules(height)
	globalAdmin := postAppV22 && app.isGlobalAdminAgent(senderID, height)
	if postAppV22 && !globalAdmin {
		return &abcitypes.ExecTxResult{Code: 64, Log: "access denied: app-v22 federation changes require a global administrator"}
	}

	// Get federation details
	_, targetOrg, _, _, status, err := app.badgerStore.GetFederation(approve.FederationID)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 64, Log: fmt.Sprintf("federation %s not found", approve.FederationID)}
	}

	// Verify status is "proposed"
	if status != "proposed" {
		return &abcitypes.ExecTxResult{Code: 64, Log: fmt.Sprintf("federation %s is %s, not proposed", approve.FederationID, status)}
	}

	// Verify the sender is a member of the target org and is its admin.
	// Multi-org members can approve federations on behalf of any org they
	// belong to as admin.
	v23AdminBypass := globalAdmin && app.postAppV23Rules(height)
	if !v23AdminBypass {
		memberOf, memberErr := app.badgerStore.IsAgentInOrg(senderID, targetOrg)
		if memberErr != nil || !memberOf {
			return &abcitypes.ExecTxResult{Code: 64, Log: fmt.Sprintf("agent %s is not a member of target org %s", senderID[:16], targetOrg)}
		}
		if !globalAdmin && !app.isOrgAdmin(targetOrg, senderID) {
			return &abcitypes.ExecTxResult{Code: 64, Log: fmt.Sprintf("access denied: %s is not admin of target org %s", senderID[:16], targetOrg)}
		}
	}

	// Update federation status to "active"
	if updateErr := app.badgerStore.UpdateFederationStatus(approve.FederationID, "active"); updateErr != nil {
		return &abcitypes.ExecTxResult{Code: 64, Log: fmt.Sprintf("badger write error: %v", updateErr)}
	}

	// Buffer PostgreSQL write
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "federation_approve",
		data: &federationApproveData{
			FederationID: approve.FederationID, Height: height,
		},
	})

	app.logger.Info().Str("federation_id", approve.FederationID).Str("approver_org", shortConsensusID(targetOrg)).Msg("federation approved")

	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("federation %s approved", approve.FederationID)}
}

func (app *SageApp) processFederationRevoke(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	revoke := parsedTx.FederationRevoke
	if revoke == nil {
		return &abcitypes.ExecTxResult{Code: 65, Log: "missing federation revoke payload"}
	}

	// Verify agent identity on-chain.
	senderID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 66, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	postAppV22 := app.postAppV22Rules(height)
	globalAdmin := postAppV22 && app.isGlobalAdminAgent(senderID, height)
	if postAppV22 && !globalAdmin {
		return &abcitypes.ExecTxResult{Code: 66, Log: "access denied: app-v22 federation changes require a global administrator"}
	}

	// Get federation details
	proposerOrg, targetOrg, _, _, status, err := app.badgerStore.GetFederation(revoke.FederationID)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 66, Log: fmt.Sprintf("federation %s not found", revoke.FederationID)}
	}

	// Must be active to revoke
	if status != "active" && status != "proposed" {
		return &abcitypes.ExecTxResult{Code: 66, Log: fmt.Sprintf("federation %s is %s, cannot revoke", revoke.FederationID, status)}
	}

	// Verify the sender is a member of either federated org and is its admin.
	// Multi-org members can revoke from whichever side of the federation they
	// hold an admin role on.
	var revokerOrg string
	v23AdminBypass := globalAdmin && app.postAppV23Rules(height)
	if v23AdminBypass {
		revokerOrg = proposerOrg
	}
	inProposer, _ := app.badgerStore.IsAgentInOrg(senderID, proposerOrg)
	inTarget, _ := app.badgerStore.IsAgentInOrg(senderID, targetOrg)
	switch {
	case v23AdminBypass:
	case inProposer && (globalAdmin || app.isOrgAdmin(proposerOrg, senderID)):
		revokerOrg = proposerOrg
	case inTarget && (globalAdmin || app.isOrgAdmin(targetOrg, senderID)):
		revokerOrg = targetOrg
	default:
		return &abcitypes.ExecTxResult{Code: 66, Log: "only an authorized member of either federated org can revoke federations"}
	}

	// Update federation status to "revoked"
	if updateErr := app.badgerStore.UpdateFederationStatus(revoke.FederationID, "revoked"); updateErr != nil {
		return &abcitypes.ExecTxResult{Code: 66, Log: fmt.Sprintf("badger write error: %v", updateErr)}
	}

	// Buffer PostgreSQL write
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "federation_revoke",
		data: &federationRevokeData{
			FederationID: revoke.FederationID, Height: height,
		},
	})

	app.logger.Info().Str("federation_id", revoke.FederationID).Str("revoker_org", shortConsensusID(revokerOrg)).Msg("federation revoked")

	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("federation %s revoked", revoke.FederationID)}
}

func (app *SageApp) processDeptRegister(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	reg := parsedTx.DeptRegister
	if reg == nil {
		return &abcitypes.ExecTxResult{Code: 70, Log: "missing dept register payload"}
	}

	// Verify agent identity on-chain — only org admins can create departments.
	senderID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 71, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	postAppV22 := app.postAppV22Rules(height)
	globalAdmin := postAppV22 && app.isGlobalAdminAgent(senderID, height)
	if postAppV22 && !globalAdmin {
		return &abcitypes.ExecTxResult{Code: 71, Log: "access denied: app-v22 department registration requires a global administrator"}
	}

	// Verify org exists
	_, _, getErr := app.badgerStore.GetOrg(reg.OrgID)
	if getErr != nil {
		return &abcitypes.ExecTxResult{Code: 71, Log: fmt.Sprintf("org %s not found", reg.OrgID)}
	}

	// Verify sender is org admin
	if !globalAdmin && !app.isOrgAdmin(reg.OrgID, senderID) {
		return &abcitypes.ExecTxResult{Code: 71, Log: fmt.Sprintf("access denied: %s is not admin of org %s", senderID[:16], reg.OrgID)}
	}

	// Use provided DeptID or generate deterministic one
	deptID := reg.DeptID
	if deptID == "" {
		h := sha256.Sum256([]byte(reg.OrgID + reg.DeptName))
		deptID = hex.EncodeToString(h[:16])
	}

	// Check dept doesn't already exist
	_, _, deptErr := app.badgerStore.GetDept(reg.OrgID, deptID)
	if deptErr == nil {
		return &abcitypes.ExecTxResult{Code: 72, Log: fmt.Sprintf("dept %s already exists in org %s", deptID, reg.OrgID)}
	}

	// Register department on-chain
	if regErr := app.badgerStore.RegisterDept(reg.OrgID, deptID, reg.DeptName, reg.Description, reg.ParentDept, height); regErr != nil {
		return &abcitypes.ExecTxResult{Code: 73, Log: fmt.Sprintf("badger write error: %v", regErr)}
	}

	// Buffer PostgreSQL write
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "dept_register",
		data: &store.DeptEntry{
			OrgID: reg.OrgID, DeptID: deptID, DeptName: reg.DeptName,
			Description: reg.Description, ParentDept: reg.ParentDept,
			CreatedHeight: height, CreatedAt: blockTime,
		},
	})

	app.logger.Info().Str("org_id", reg.OrgID).Str("dept_id", deptID).Str("name", reg.DeptName).Msg("department registered")

	return &abcitypes.ExecTxResult{Code: 0, Data: []byte(deptID), Log: fmt.Sprintf("dept %s registered in org %s", deptID, reg.OrgID)}
}

func (app *SageApp) processDeptAddMember(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	add := parsedTx.DeptAddMember
	if add == nil {
		return &abcitypes.ExecTxResult{Code: 74, Log: "missing dept add member payload"}
	}

	// Verify agent identity on-chain — only org admins can add dept members.
	senderID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 75, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	postAppV22 := app.postAppV22Rules(height)
	globalAdmin := postAppV22 && app.isGlobalAdminAgent(senderID, height)
	if postAppV22 && !globalAdmin {
		return &abcitypes.ExecTxResult{Code: 75, Log: "access denied: app-v22 department membership changes require a global administrator"}
	}
	if isRoot, rootErr := app.appV23IsRootIdentity(add.AgentID, height); rootErr != nil || isRoot {
		return appV23ControlDenied()
	}
	if postAppV22 && (!isCanonicalAgentID(add.AgentID) || !app.badgerStore.IsAgentRegistered(add.AgentID)) {
		return &abcitypes.ExecTxResult{Code: 75, Log: "invalid or unregistered target agent ID"}
	}
	if !globalAdmin && !app.isOrgAdmin(add.OrgID, senderID) {
		return &abcitypes.ExecTxResult{Code: 75, Log: fmt.Sprintf("access denied: %s is not admin of org %s", shortConsensusID(senderID), add.OrgID)}
	}

	// Verify dept exists
	_, _, deptErr := app.badgerStore.GetDept(add.OrgID, add.DeptID)
	if deptErr != nil {
		return &abcitypes.ExecTxResult{Code: 76, Log: fmt.Sprintf("dept %s not found in org %s", add.DeptID, add.OrgID)}
	}

	// Validate clearance level (0-4)
	if uint8(add.Clearance) > 4 {
		return &abcitypes.ExecTxResult{Code: 76, Log: "invalid clearance level: must be 0-4"}
	}

	// Add member to department on-chain
	if addErr := app.badgerStore.AddDeptMember(add.OrgID, add.DeptID, add.AgentID, uint8(add.Clearance), add.Role, height); addErr != nil {
		return &abcitypes.ExecTxResult{Code: 77, Log: fmt.Sprintf("badger write error: %v", addErr)}
	}

	// Buffer PostgreSQL write
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "dept_member",
		data: &store.DeptMemberEntry{
			OrgID: add.OrgID, DeptID: add.DeptID, AgentID: add.AgentID,
			Clearance: store.ClearanceLevel(add.Clearance), Role: add.Role,
			CreatedHeight: height, CreatedAt: blockTime,
		},
	})

	app.logger.Info().Str("org_id", add.OrgID).Str("dept_id", add.DeptID).Str("agent", shortConsensusID(add.AgentID)).Msg("member added to dept")

	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("member %s added to dept %s", shortConsensusID(add.AgentID), add.DeptID)}
}

func (app *SageApp) processDeptRemoveMember(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	rem := parsedTx.DeptRemoveMember
	if rem == nil {
		return &abcitypes.ExecTxResult{Code: 78, Log: "missing dept remove member payload"}
	}

	// Verify agent identity on-chain — only org admins can remove dept members.
	senderID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 79, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	postAppV22 := app.postAppV22Rules(height)
	globalAdmin := postAppV22 && app.isGlobalAdminAgent(senderID, height)
	if postAppV22 && !globalAdmin {
		return &abcitypes.ExecTxResult{Code: 79, Log: "access denied: app-v22 department membership changes require a global administrator"}
	}
	if isRoot, rootErr := app.appV23IsRootIdentity(rem.AgentID, height); rootErr != nil || isRoot {
		return appV23ControlDenied()
	}
	if !globalAdmin && !app.isOrgAdmin(rem.OrgID, senderID) {
		return &abcitypes.ExecTxResult{Code: 79, Log: fmt.Sprintf("access denied: %s is not admin of org %s", shortConsensusID(senderID), rem.OrgID)}
	}

	// Remove member from department on-chain
	if remErr := app.badgerStore.RemoveDeptMember(rem.OrgID, rem.DeptID, rem.AgentID); remErr != nil {
		return &abcitypes.ExecTxResult{Code: 79, Log: fmt.Sprintf("badger write error: %v", remErr)}
	}

	// Buffer PostgreSQL write
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "dept_member_remove",
		data: &deptMemberRemoveData{
			OrgID: rem.OrgID, DeptID: rem.DeptID, AgentID: rem.AgentID, Height: height,
		},
	})

	app.logger.Info().Str("org_id", rem.OrgID).Str("dept_id", rem.DeptID).Str("agent", shortConsensusID(rem.AgentID)).Msg("member removed from dept")

	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("member %s removed from dept %s", shortConsensusID(rem.AgentID), rem.DeptID)}
}

func (app *SageApp) processAgentRegister(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	reg := parsedTx.AgentRegister
	if reg == nil {
		return &abcitypes.ExecTxResult{Code: 60, Log: "missing agent register payload"}
	}

	// Verify agent identity on-chain via embedded Ed25519 proof.
	agentID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 60, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	credentialID := agentID
	if isRoot, rootErr := app.appV23IsRootIdentity(credentialID, height); rootErr != nil || isRoot {
		return appV23ControlDenied()
	}
	policyID, err := app.appV23PrincipalIDForCredential(credentialID, height)
	if err != nil {
		return appV23ControlDenied()
	}

	// Use authenticated agent ID if payload didn't specify one
	regAgentID := reg.AgentID
	if regAgentID == "" {
		regAgentID = policyID
	}
	if app.postAppV22Rules(height) {
		if app.postAppV23Rules(height) &&
			(regAgentID == credentialID || regAgentID == policyID) {
			regAgentID = policyID
		} else if regAgentID != credentialID {
			return &abcitypes.ExecTxResult{Code: 60, Log: "access denied: app-v22 agent registration must bind the payload agent ID to the authenticated signer"}
		}
		if !isCanonicalAgentID(regAgentID) {
			return &abcitypes.ExecTxResult{Code: 60, Log: "invalid agent ID: expected canonical lowercase Ed25519 public key"}
		}
	}

	// Idempotent: if already registered, still buffer offchain write to backfill on_chain_height.
	// IMPORTANT (v6.8.4): copy ALL on-chain fields from the existing record — including OrgID,
	// DeptID, DomainAccess, VisibleAgents, and Capabilities — into the AgentEntry. The flush handler at
	// case "agent_register" falls back to UpdateAgent on UNIQUE-constraint failure, and
	// UpdateAgent writes the whole row. Omitting permission fields here silently zeros out
	// network_agents.{org_id, dept_id, domain_access, visible_agents, capabilities} in the SQL mirror on
	// every re-register, breaking cross-agent visibility for any agent whose bridge calls
	// register_agent() at startup after permissions were granted.
	if app.badgerStore.IsAgentRegistered(regAgentID) {
		existing, _ := app.badgerStore.GetRegisteredAgent(regAgentID)
		if existing != nil {
			app.pendingWrites = append(app.pendingWrites, pendingWrite{
				writeType: "agent_register",
				data: &store.AgentEntry{
					AgentID:        regAgentID,
					Name:           existing.Name,
					RegisteredName: existing.RegisteredName,
					Role:           existing.Role,
					BootBio:        existing.BootBio,
					Provider:       existing.Provider,
					P2PAddress:     existing.P2PAddress,
					Status:         "active",
					Clearance:      int(existing.Clearance),
					OrgID:          existing.OrgID,
					DeptID:         existing.DeptID,
					DomainAccess:   existing.DomainAccess,
					VisibleAgents:  existing.VisibleAgents,
					Capabilities:   existing.Capabilities,
					OnChainHeight:  existing.RegisteredAt,
					CreatedAt:      blockTime,
				},
			})
			return &abcitypes.ExecTxResult{Code: 0, Data: []byte(regAgentID), Log: fmt.Sprintf("agent %s already registered", shortConsensusID(regAgentID))}
		}
	}

	// Register agent on-chain (BadgerDB)
	role := reg.Role
	if role == "" {
		role = "member"
	}
	if app.postAppV23Rules(height) {
		// Registration is identity creation only. Every fresh principal starts
		// as restricted Member/mask30 with no enrollment and therefore remains
		// pending until one atomic tx36 assigns its real local policy.
		role = store.AppV23RoleMember
	}
	// app-v9: close the self-grantable-admin hole. Pre-fork, processAgentRegister
	// took role straight from the wire, so ANY key could self-register as "admin"
	// with only a self-signature (audited at bootstrapAdminFromSQL: "pre-fix,
	// anyone could grab admin on a fresh chain by being first to call
	// /v1/agent/register with role=admin"). The 2/3 governance quorum + app-v8
	// consensus sig-verification are the REAL upgrade gate, so this is
	// defence-in-depth, but it removes the cheap path to a privileged role.
	//
	// Post-fork the global "admin" role can no longer be MINTED over the wire; a
	// self-registration claiming it is silently downgraded to "member" (the tx
	// still succeeds — gentler than a reject, and a reject would turn a
	// previously-accepted tx into a rejected one, a needless replay regression).
	// Legitimate admins are unaffected: an already-registered admin re-registering
	// hits the idempotent branch above (existing.Role preserved), and a fresh
	// operator admin still arrives via the operator-blessed bootstrapAdminFromSQL
	// path (processAgentSetPermission). Org-scoped roles are set elsewhere
	// (processOrgAddMember, gated by org-admin) and are untouched.
	if role == "admin" {
		postV9 := app.postAppV9Rules(height)
		recordAppV9Branch(postV9) // both branches counted so the dashboard sees the pre/post split
		if postV9 {
			app.logger.Warn().Str("agent_id", shortConsensusID(regAgentID)).Msg("app-v9: wire-supplied role=admin on self-registration downgraded to member")
			role = "member"
		}
	}
	initialCapabilities := store.AgentCapabilities(0)
	if app.postAppV22Rules(height) {
		initialCapabilities = store.DefaultSelfRegisteredAgentCapabilities
	}
	if regErr := app.badgerStore.RegisterAgentWithCapabilities(
		regAgentID,
		reg.Name,
		role,
		reg.BootBio,
		reg.Provider,
		reg.P2PAddress,
		height,
		initialCapabilities,
	); regErr != nil {
		return &abcitypes.ExecTxResult{Code: 61, Log: fmt.Sprintf("badger write error: %v", regErr)}
	}

	// Buffer offchain write — create agent in SQLite/Postgres
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "agent_register",
		data: &store.AgentEntry{
			AgentID:        regAgentID,
			Name:           reg.Name,
			RegisteredName: reg.Name, // Immutable — original identity preserved forever
			Role:           role,
			BootBio:        reg.BootBio,
			Provider:       reg.Provider,
			P2PAddress:     reg.P2PAddress,
			Status:         "active",
			Clearance:      1, // Default: INTERNAL
			Capabilities:   initialCapabilities,
			OnChainHeight:  height,
			CreatedAt:      blockTime,
		},
	})

	app.logger.Info().Str("agent_id", shortConsensusID(regAgentID)).Str("name", reg.Name).Str("provider", reg.Provider).Msg("agent registered on-chain")

	return &abcitypes.ExecTxResult{Code: 0, Data: []byte(regAgentID), Log: fmt.Sprintf("agent %s registered", shortConsensusID(regAgentID))}
}

func (app *SageApp) processAgentUpdate(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	upd := parsedTx.AgentUpdateTx
	if upd == nil {
		return &abcitypes.ExecTxResult{Code: 62, Log: "missing agent update payload"}
	}

	// Verify agent identity. Ordinary agents may still update only themselves.
	// Starting at app-v26 H+1, current CEREBRUM Root or an active delegated
	// Admin may change another local agent's mutable display name. That narrow
	// operator path must preserve the target's boot bio byte-for-byte; generic
	// AgentUpdate must never become an operator metadata rewrite primitive.
	senderCredentialID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 62, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}
	senderID, err := app.appV23PrincipalIDForCredential(senderCredentialID, height)
	if err != nil {
		return appV23ControlDenied()
	}

	targetID := upd.AgentID
	if targetID == "" {
		targetID = senderID
	}
	if app.postAppV23Rules(height) && targetID == senderCredentialID {
		targetID = senderID
	}

	// Agent must be registered
	if !app.badgerStore.IsAgentRegistered(targetID) {
		return &abcitypes.ExecTxResult{Code: 64, Log: fmt.Sprintf("agent %s not registered", shortConsensusID(targetID))}
	}
	current, getErr := app.badgerStore.GetRegisteredAgent(targetID)
	if getErr != nil {
		return &abcitypes.ExecTxResult{Code: 65, Log: fmt.Sprintf("agent record lookup failed: %v", getErr)}
	}

	operatorRename := senderID != targetID
	if operatorRename {
		if !app.postAppV26Rules(height) {
			return &abcitypes.ExecTxResult{Code: 63, Log: fmt.Sprintf("access denied: %s cannot update agent %s", shortConsensusID(senderID), shortConsensusID(targetID))}
		}
		isRootTarget, rootTargetErr := app.appV23IsRootIdentity(targetID, height)
		if rootTargetErr != nil || isRootTarget {
			return appV23ControlDenied()
		}
		root, _, role, actorErr := app.appV23Actor(senderCredentialID)
		if actorErr != nil || root == nil || role == nil ||
			(senderCredentialID != root.CredentialID && role.Role != store.AppV23RoleAdmin) {
			return appV23ControlDenied()
		}
		if !utf8.ValidString(upd.Name) || strings.TrimSpace(upd.Name) != upd.Name || upd.Name == "" || len(upd.Name) > 128 {
			return &abcitypes.ExecTxResult{Code: 63, Log: "access denied: operator display name must be 1-128 trimmed UTF-8 bytes"}
		}
		if upd.BootBio != current.BootBio {
			return &abcitypes.ExecTxResult{Code: 63, Log: "access denied: operator display-name update must preserve the agent boot bio"}
		}
	} else if isRoot, rootErr := app.appV23IsRootIdentity(senderCredentialID, height); rootErr != nil || isRoot {
		// Root is sovereign authority, never an editable ordinary agent.
		return appV23ControlDenied()
	}
	if app.appV20StrictFinalize {
		candidate := *current
		candidate.Name = upd.Name
		candidate.BootBio = upd.BootBio
		if sizeErr := validateAppV20AgentRecord(&candidate); sizeErr != nil {
			return &abcitypes.ExecTxResult{Code: appV20ResourceLimitCode, Log: "app-v20 resource limit: " + sizeErr.Error()}
		}
	}

	// Update mutable display name + bio only.
	// RegisteredName is the permanent on-chain identity and is NEVER modified by AgentUpdate.
	if updErr := app.badgerStore.UpdateAgentMeta(targetID, upd.Name, upd.BootBio); updErr != nil {
		return &abcitypes.ExecTxResult{Code: 65, Log: fmt.Sprintf("badger write error: %v", updErr)}
	}

	// Buffer offchain write
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "agent_update",
		data: &agentUpdateData{
			AgentID: targetID,
			Name:    upd.Name,
			BootBio: upd.BootBio,
		},
	})

	app.logger.Info().Str("agent_id", shortConsensusID(targetID)).Str("name", upd.Name).Msg("agent metadata updated")

	return &abcitypes.ExecTxResult{Code: 0, Data: []byte(targetID), Log: fmt.Sprintf("agent %s updated", shortConsensusID(targetID))}
}

// bootstrapAdminFromSQL handles the v6.8.5 admin-bootstrap escape hatch.
//
// Some deployment paths write `network_agents.role='admin'` to SQL out of
// band and rely on a fire-and-forget chain register tx to materialize the
// matching on-chain record (cmd/sage-gui/node.go:1145 startup seeding,
// web/network_handler.go:163 GUI Create Agent form). When the broadcast
// silently drops — CometBFT not yet ready, network blip, retry budget
// exhausted — SQL has the admin row but BadgerDB doesn't, and every
// subsequent admin-only op fails with "sender agent X not registered".
// Levelup's prod chain hit exactly this state (visibility kept working
// only via permissions baked in before the divergence).
//
// This helper detects the SQL-but-not-chain split and self-heals it.
// On match (SQL row exists with role="admin") we register the sender
// on-chain at the current height with the SQL-derived role, mirror the
// SQL clearance/orgs onto BadgerDB, and buffer an agent_register
// pendingWrite so on_chain_height is reconciled in the SQL mirror.
//
// Security invariants (audited 2026-05-03 — security@ for the picky):
//   - Trigger requires `sqlAgent.Role == "admin"` (strict equality). No
//     role-string fuzzing, no escalation from member/observer.
//   - Only fires when BadgerDB has NO record at all for the sender.
//     If BadgerDB knows the agent (any role), this is a no-op — no
//     downgrade-then-upgrade attack.
//   - SQL `role='admin'` is the existing trust source: only operator-
//     authenticated paths can set it (sage-gui startup with local
//     validator key, GUI Create Agent under authMiddleware, direct
//     filesystem write). This fix introduces no new write path.
//   - Net hardening: pre-fix, anyone could grab admin on a fresh chain
//     by being first to call /v1/agent/register with role="admin".
//     Post-fix, an unregistered set_agent_permission caller still has
//     to back their claim with a pre-existing operator-blessed SQL row.
//   - The downstream auth gates in processAgentSetPermission (clearance
//     ceiling, org-scope check, target-org consent) still run after the
//     bootstrap. Auto-register only fixes the "is sender on chain at
//     all" question, not "what is the sender allowed to do".
//
// Returns the freshly registered OnChainAgent (suitable for the caller's
// downstream auth check) and true on success, or (nil, false) if SQL has
// no admin record for senderID.
func (app *SageApp) bootstrapAdminFromSQL(senderID string, height int64, blockTime time.Time) (*store.OnChainAgent, bool) {
	// app-v11 (#36): disable the SQL→chain admin bootstrap on the consensus path.
	// It reads app.offchainStore (per-node SQLite, seeded divergently — each node
	// admins its own validator slot keyed by its own agent.key) and writes a
	// BadgerDB agent: record that enters the AppHash, so on a multi-validator chain
	// it diverges the AppHash and halts consensus. Post-app-v11 the chain-admin is
	// established deterministically at the app-v11 activation block (#35) instead; callers fall through
	// to their existing not-registered rejection. Gated on postAppV11Rules
	// (subsumption-OR) so a skip-ahead chain that activates a higher fork without
	// app-v11 still suppresses it. Collapses to a no-op on every existing chain
	// (appV11AppliedHeight==0), so historical blocks replay byte-identically.
	//
	// An existing chain keeps any admin it already materialized (the agent: record
	// persists in BadgerDB) — only the FUTURE self-heal is removed. The admin-less
	// case is covered deterministically at the app-v11 activation block by
	// materializeAppV11Admin (from the committed validator set), so disabling this
	// per-node-SQL path here cannot strand a chain.
	postV11 := app.postAppV11Rules(height)
	recordAppV11Branch(postV11)
	if postV11 {
		return nil, false
	}
	if app.offchainStore == nil {
		return nil, false
	}
	sqlAgent, err := app.offchainStore.GetAgent(context.Background(), senderID)
	if err != nil || sqlAgent == nil || sqlAgent.Role != "admin" {
		return nil, false
	}

	// Register on-chain with the SQL-derived role. Use the SQL display
	// name as both Name and (via RegisterAgent) RegisteredName.
	if regErr := app.badgerStore.RegisterAgent(senderID, sqlAgent.Name, "admin", sqlAgent.BootBio, sqlAgent.Provider, sqlAgent.P2PAddress, height); regErr != nil {
		app.logger.Warn().Err(regErr).Str("agent_id", senderID[:16]).Msg("admin bootstrap: badger RegisterAgent failed")
		return nil, false
	}

	// Mirror SQL's clearance + org assignments onto the on-chain record so
	// downstream auth checks (clearance ceiling, org-scope) match SQL.
	// Skip when SQL has nothing to mirror — RegisterAgent already seeded
	// clearance=1 (INTERNAL default).
	if sqlAgent.Clearance > 0 || sqlAgent.OrgID != "" || sqlAgent.DeptID != "" || sqlAgent.DomainAccess != "" || sqlAgent.VisibleAgents != "" {
		clearance := uint8(sqlAgent.Clearance) // #nosec G115 -- clearance is 0-4
		if permErr := app.badgerStore.SetAgentPermission(senderID, clearance, sqlAgent.DomainAccess, sqlAgent.VisibleAgents, sqlAgent.OrgID, sqlAgent.DeptID); permErr != nil {
			app.logger.Warn().Err(permErr).Str("agent_id", senderID[:16]).Msg("admin bootstrap: badger SetAgentPermission failed (continuing — chain register succeeded)")
		}
	}

	// Buffer SQL flush so on_chain_height (and any drift on RegisteredName /
	// permission columns) is reconciled. Mirrors the v6.8.4 idempotent
	// re-register path's full-field copy so the SQL mirror doesn't get
	// blanked.
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "agent_register",
		data: &store.AgentEntry{
			AgentID:        senderID,
			Name:           sqlAgent.Name,
			RegisteredName: sqlAgent.RegisteredName,
			Role:           "admin",
			BootBio:        sqlAgent.BootBio,
			Provider:       sqlAgent.Provider,
			P2PAddress:     sqlAgent.P2PAddress,
			Status:         "active",
			Clearance:      sqlAgent.Clearance,
			OrgID:          sqlAgent.OrgID,
			DeptID:         sqlAgent.DeptID,
			DomainAccess:   sqlAgent.DomainAccess,
			VisibleAgents:  sqlAgent.VisibleAgents,
			Capabilities:   sqlAgent.Capabilities,
			OnChainHeight:  height,
			CreatedAt:      blockTime,
		},
	})

	app.logger.Info().Str("agent_id", senderID[:16]).Str("name", sqlAgent.Name).Int64("height", height).Msg("admin bootstrap: auto-registered SQL-trusted admin on-chain (v6.8.5)")

	onChain, getErr := app.badgerStore.GetRegisteredAgent(senderID)
	if getErr != nil || onChain == nil {
		return nil, false
	}
	return onChain, true
}

func (app *SageApp) processAgentSetPermission(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	perm := parsedTx.AgentSetPermission
	if perm == nil {
		return &abcitypes.ExecTxResult{Code: 66, Log: "missing agent set permission payload"}
	}
	if app.postAppV23Rules(height) {
		// app-v23 policy is an atomic enrollment+role+profile record. Continuing
		// to mutate the legacy agent projection independently would create two
		// conflicting authorities and let a raw transaction bypass profile
		// compatibility.
		return appV23ControlDenied()
	}

	// Verify sender's on-chain identity (Ed25519 proof embedded in tx).
	senderID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 66, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}

	// Sender must be registered. v6.8.5: when BadgerDB has no record but
	// SQL has them with role="admin", auto-register on chain (see
	// bootstrapAdminFromSQL for the security invariants). Symmetric with
	// v6.8.4's idempotent-re-register graceful-edge-case philosophy.
	senderAgent, senderErr := app.badgerStore.GetRegisteredAgent(senderID)
	if senderErr != nil {
		if recovered, ok := app.bootstrapAdminFromSQL(senderID, height, blockTime); ok {
			senderAgent = recovered
		} else {
			return &abcitypes.ExecTxResult{Code: 67, Log: fmt.Sprintf("sender agent %s not registered", senderID[:16])}
		}
	}

	// Target agent must be registered (read first so we can compute auth against its org).
	if app.postAppV22Rules(height) && !isCanonicalAgentID(perm.AgentID) {
		return &abcitypes.ExecTxResult{Code: 68, Log: "invalid target agent ID: expected canonical lowercase Ed25519 public key"}
	}
	if !app.badgerStore.IsAgentRegistered(perm.AgentID) {
		return &abcitypes.ExecTxResult{Code: 68, Log: fmt.Sprintf("target agent %s not registered", shortConsensusID(perm.AgentID))}
	}

	// Read the target's current on-chain permissions so we can detect
	// privilege-changing fields (clearance raise, org rewrite, etc.) that
	// require additional authority beyond bare "can write to this row".
	targetAgent, targetErr := app.badgerStore.GetRegisteredAgent(perm.AgentID)
	if targetErr != nil {
		return &abcitypes.ExecTxResult{Code: 68, Log: fmt.Sprintf("target agent %s lookup failed", shortConsensusID(perm.AgentID))}
	}
	capabilitiesPresent := perm.CapabilitiesPresent || perm.Capabilities != 0
	requestedCapabilities := targetAgent.Capabilities
	if capabilitiesPresent {
		requestedCapabilities = store.AgentCapabilities(perm.Capabilities)
	}
	if !app.postAppV22Rules(height) && capabilitiesPresent {
		return &abcitypes.ExecTxResult{Code: 67, Log: "agent capabilities require app-v22"}
	}
	if app.postAppV22Rules(height) && !requestedCapabilities.Valid() {
		return &abcitypes.ExecTxResult{Code: 67, Log: fmt.Sprintf("unknown agent capability bits: 0x%x", uint32(requestedCapabilities&^store.KnownAgentCapabilities))}
	}
	requestedOrgID := targetAgent.OrgID
	if perm.OrgID != "" {
		requestedOrgID = perm.OrgID
	}
	requestedDeptID := targetAgent.DeptID
	if perm.DeptID != "" {
		requestedDeptID = perm.DeptID
	}
	permissionsChanged := perm.Clearance != targetAgent.Clearance ||
		perm.DomainAccess != targetAgent.DomainAccess ||
		perm.VisibleAgents != targetAgent.VisibleAgents ||
		requestedOrgID != targetAgent.OrgID ||
		requestedDeptID != targetAgent.DeptID ||
		requestedCapabilities != targetAgent.Capabilities
	if app.postAppV22Rules(height) && permissionsChanged && senderAgent.Role != "admin" {
		return &abcitypes.ExecTxResult{Code: 67, Log: "access denied: only a global administrator can change agent permissions after app-v22"}
	}

	// Auth model: a caller may write `agent_set_permission` on a target if
	// any of these hold:
	//   1. Self-set — the caller IS the target. Cannot raise own clearance,
	//      cannot move themselves into an org they don't already belong to.
	//   2. Global admin — caller's on-chain `Role == "admin"` (legacy
	//      deployment-admin from genesis bootstrap). Treated as max
	//      clearance.
	//   3. Org admin — caller is an org member with role="admin" in an org
	//      the target also belongs to. Cannot raise the target's clearance
	//      above the caller's own clearance in that org. Cannot move the
	//      target into an org the caller is not also an admin of.
	const globalAdminClearance uint8 = 4 // TopSecret — admin's effective ceiling
	authMode := ""
	callerMaxClearance := senderAgent.Clearance
	switch {
	case senderID == perm.AgentID:
		authMode = "self"
	case senderAgent.Role == "admin":
		authMode = "global"
		callerMaxClearance = globalAdminClearance
	default:
		targetOrgs, listErr := app.badgerStore.ListAgentOrgs(perm.AgentID)
		if listErr == nil {
			for _, orgID := range targetOrgs {
				cl, role, mErr := app.badgerStore.GetMemberClearance(orgID, senderID)
				if mErr == nil && role == "admin" {
					authMode = "org"
					if cl > callerMaxClearance {
						callerMaxClearance = cl
					}
				}
			}
		}
	}
	if authMode == "" {
		return &abcitypes.ExecTxResult{Code: 67, Log: "access denied"}
	}
	// Clamp: new clearance must not exceed the caller's effective ceiling.
	// Self-set callers can lower but not raise; org admins are bounded by
	// their own clearance in the shared org; global admins go to TopSecret.
	if perm.Clearance > callerMaxClearance {
		return &abcitypes.ExecTxResult{Code: 67, Log: "access denied"}
	}

	// OrgID change requires extra authority: an org admin moving the target
	// to a different org must also be admin of the destination org; a
	// self-setter must already belong to the destination org (no
	// self-onboarding into restricted orgs).
	if perm.OrgID != "" && perm.OrgID != targetAgent.OrgID {
		switch authMode {
		case "org":
			_, role, _ := app.badgerStore.GetMemberClearance(perm.OrgID, senderID)
			if role != "admin" {
				return &abcitypes.ExecTxResult{Code: 67, Log: "access denied"}
			}
		case "self":
			members, _ := app.badgerStore.ListAgentOrgs(senderID)
			inDest := false
			for _, m := range members {
				if m == perm.OrgID {
					inDest = true
					break
				}
			}
			if !inDest {
				return &abcitypes.ExecTxResult{Code: 67, Log: "access denied"}
			}
		}
	}
	if app.appV20StrictFinalize {
		candidate := *targetAgent
		candidate.Clearance = perm.Clearance
		candidate.DomainAccess = perm.DomainAccess
		candidate.VisibleAgents = perm.VisibleAgents
		candidate.Capabilities = requestedCapabilities
		if perm.OrgID != "" {
			candidate.OrgID = perm.OrgID
		}
		if perm.DeptID != "" {
			candidate.DeptID = perm.DeptID
		}
		if sizeErr := validateAppV20AgentRecord(&candidate); sizeErr != nil {
			return &abcitypes.ExecTxResult{Code: appV20ResourceLimitCode, Log: "app-v20 resource limit: " + sizeErr.Error()}
		}
	}

	// Update permissions on-chain
	if permErr := app.badgerStore.SetAgentPermissionWithCapabilities(
		perm.AgentID,
		perm.Clearance,
		perm.DomainAccess,
		perm.VisibleAgents,
		perm.OrgID,
		perm.DeptID,
		requestedCapabilities,
	); permErr != nil {
		return &abcitypes.ExecTxResult{Code: 69, Log: fmt.Sprintf("badger write error: %v", permErr)}
	}

	// Buffer offchain write
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "agent_permission",
		data: &agentPermissionData{
			AgentID:       perm.AgentID,
			Clearance:     int(perm.Clearance),
			DomainAccess:  perm.DomainAccess,
			VisibleAgents: perm.VisibleAgents,
			OrgID:         perm.OrgID,
			DeptID:        perm.DeptID,
			Capabilities:  requestedCapabilities,
		},
	})

	app.logger.Info().Str("agent_id", shortConsensusID(perm.AgentID)).Uint8("clearance", perm.Clearance).Str("set_by", shortConsensusID(senderID)).Msg("agent permissions updated")

	return &abcitypes.ExecTxResult{Code: 0, Data: []byte(perm.AgentID), Log: fmt.Sprintf("agent %s permissions updated", shortConsensusID(perm.AgentID))}
}

func (app *SageApp) processMemoryReassign(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	reassign := parsedTx.MemoryReassign
	if reassign == nil {
		return &abcitypes.ExecTxResult{Code: 66, Log: "missing memory reassign payload"}
	}
	if app.postAppV23Rules(height) {
		// App-v23 makes historical authorship part of the immutable canonical
		// memory envelope. The legacy transaction only rewrites SQLite and has
		// no deterministic canonical author index to update, so accepting it
		// would quarantine every moved row on the next projection audit.
		return &abcitypes.ExecTxResult{
			Code: 66,
			Log:  "memory reassign is retired after app-v23: canonical authorship is immutable",
		}
	}

	// Verify sender is admin — only admins can reassign memories.
	senderID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 66, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}

	// v6.8.5: same admin-bootstrap escape hatch as processAgentSetPermission.
	senderAgent, senderErr := app.badgerStore.GetRegisteredAgent(senderID)
	if senderErr != nil {
		if recovered, ok := app.bootstrapAdminFromSQL(senderID, height, blockTime); ok {
			senderAgent = recovered
		} else {
			return &abcitypes.ExecTxResult{Code: 67, Log: fmt.Sprintf("sender agent %s not registered", senderID[:16])}
		}
	}
	if senderAgent.Role != "admin" {
		return &abcitypes.ExecTxResult{Code: 67, Log: fmt.Sprintf("access denied: %s is not an admin", senderID[:16])}
	}

	// Target agent must be registered on-chain
	if !app.badgerStore.IsAgentRegistered(reassign.TargetAgentID) {
		return &abcitypes.ExecTxResult{Code: 68, Log: fmt.Sprintf("target agent %s not registered", shortConsensusID(reassign.TargetAgentID))}
	}

	// Source agent does NOT need to be registered — that's the whole point:
	// unregistered agents have orphaned memories that need to be merged.

	// Buffer offchain write — the actual SQLite UPDATE happens in flushPendingWrites
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "memory_reassign",
		data: &memoryReassignData{
			SourceAgentID: reassign.SourceAgentID,
			TargetAgentID: reassign.TargetAgentID,
		},
	})

	app.logger.Info().
		Str("source", shortConsensusID(reassign.SourceAgentID)).
		Str("target", shortConsensusID(reassign.TargetAgentID)).
		Str("admin", shortConsensusID(senderID)).
		Msg("memory reassignment approved on-chain")

	return &abcitypes.ExecTxResult{
		Code: 0,
		Data: []byte(reassign.TargetAgentID),
		Log:  fmt.Sprintf("memories reassigned from %s to %s", shortConsensusID(reassign.SourceAgentID), shortConsensusID(reassign.TargetAgentID)),
	}
}

func (app *SageApp) processEpoch(height int64, blockTime time.Time, strict ...bool) error {
	strictConsensusErrors := len(strict) > 0 && strict[0]
	epochNum := poe.EpochNumber(height)
	app.state.EpochNum = epochNum
	app.logger.Info().Int64("epoch", epochNum).Int64("height", height).Msg("epoch boundary")
	metrics.EpochCurrent.Set(float64(epochNum))

	validators := app.validators.GetAll()

	// Historical epochs scan the vstats prefix exactly as before. App-v20 reads
	// only the bounded current validator roster, so stale statistics left by
	// years of validator churn cannot turn one epoch boundary into an unbounded
	// transaction/read workload.
	allStats := make(map[string]*store.ValidatorStats, len(validators))
	if strictConsensusErrors || app.postAppV20Fork(height) {
		for _, current := range validators {
			stats, err := app.badgerStore.GetValidatorStats(current.ID)
			if err != nil {
				app.logger.Error().Err(err).Str("validator", current.ID).Msg("failed to get app-v20 validator stats for epoch")
				return fmt.Errorf("read validator stats for %q: %w", current.ID, err)
			}
			allStats[current.ID] = stats
		}
	} else {
		var err error
		allStats, err = app.badgerStore.GetAllValidatorStats()
		if err != nil {
			app.logger.Error().Err(err).Msg("failed to get validator stats for epoch")
			if strictConsensusErrors {
				return fmt.Errorf("scan validator stats: %w", err)
			}
			return nil
		}
	}

	// v8.3: post-fork, accuracy is the verdict-correctness EWMA persisted in
	// vstats: (UpdateVerdictStats) and corroboration is the real per-validator
	// verdict-match count. Pre-fork keeps the Phase-1 accept-ratio blend +
	// hardcoded-0 corroboration so v8.2.x blocks replay byte-identical. The
	// strict-> gate means the activation block H_act itself is still pre-fork.
	postV83 := app.postV8_3Fork(height)
	postV29 := app.postAppV29Fork(height)

	// Compute raw PoE weights for each validator
	rawWeights := make(map[string]float64, len(validators))
	epochDetails := make(map[string]*store.EpochScore, len(validators))

	for _, v := range validators {
		stats := allStats[v.ID]

		// Accuracy (A), recency (T), corroboration (S).
		var accuracy, recencyScore, corrScore float64
		if postV83 {
			// Post-fork: verdict-correctness EWMA accuracy, recency from last
			// vote, and the real lifetime corroboration count — all from the
			// shared poeFactorsPostV83 helper so the per-epoch scalar weight and
			// v8.4's per-memory domain-conditional quorum weight compute these
			// three factors with byte-identical arithmetic. A validator absent
			// from vstats: reconstructs as EWMATracker{0,0,0} → 0.5 cold-start.
			if postV29 {
				accuracy, recencyScore, corrScore = poeFactorsPostV29(stats, height, blockTime)
			} else {
				accuracy, recencyScore, corrScore = poeFactorsPostV83(stats, height, blockTime)
			}
		} else {
			// Phase-1 (pre-fork): accept-ratio accuracy blend, recency from last
			// vote, corroboration hardcoded 0 — byte-identical to v8.2.x.
			if stats != nil && stats.TotalVotes > 0 {
				realAccuracy := float64(stats.AcceptVotes) / float64(stats.TotalVotes)
				// Cold-start blending: blend with 0.5 prior, full weight at K_min=10
				blendFactor := float64(stats.TotalVotes) / 10.0
				if blendFactor > 1.0 {
					blendFactor = 1.0
				}
				accuracy = blendFactor*realAccuracy + (1.0-blendFactor)*0.5
			} else {
				accuracy = 0.5 // Cold-start prior
			}

			if stats != nil && stats.LastBlockHeight > 0 {
				// Approximate: each block ~3s, so blocks_ago * 3s = seconds since last active
				blocksSinceLast := height - int64(stats.LastBlockHeight) // #nosec G115 -- block height fits in int64
				if blocksSinceLast < 0 {
					blocksSinceLast = 0
				}
				hoursSinceLast := float64(blocksSinceLast) * 3.0 / 3600.0
				recencyScore = poe.RecencyScore(blockTime.Add(-time.Duration(hoursSinceLast*float64(time.Hour))), blockTime)
			} else {
				recencyScore = poe.EpsilonFloor // No activity
			}

			corrScore = poe.CorroborationScore(0, poe.CorrMax)
		}

		// Domain (D): the per-epoch scalar weight keeps the neutral 0.5 baseline
		// even post-v8.4. v8.4 realizes the domain factor PER-MEMORY in
		// checkAndApplyQuorum — a validator's vote on a domain-D memory is
		// weighted by its verdict-correctness in D. This scalar is only the
		// fallback weight for shared/unknown-domain memories, where subject-matter
		// expertise is meaningless by design, so 0.5 (neutral) is the right
		// baseline here. See docs/v8.4-PLAN.md.
		domainScore := 0.5

		// Compute PoE weight
		weight := poe.ComputeWeight(accuracy, domainScore, recencyScore, corrScore)
		if postV29 {
			weight = poe.ComputeWeightDeterministic(accuracy, domainScore, recencyScore, corrScore)
		}
		rawWeights[v.ID] = weight

		epochDetails[v.ID] = &store.EpochScore{
			EpochNum:     epochNum,
			BlockHeight:  height,
			ValidatorID:  v.ID,
			Accuracy:     accuracy,
			DomainScore:  domainScore,
			RecencyScore: recencyScore,
			CorrScore:    corrScore,
			RawWeight:    weight,
		}

		app.logger.Info().
			Str("validator", v.ID).
			Float64("accuracy", accuracy).
			Float64("domain", domainScore).
			Float64("recency", recencyScore).
			Float64("corr", corrScore).
			Float64("raw_weight", weight).
			Int64("epoch", epochNum).
			Msg("epoch score computed")
	}

	// Normalize weights with rep cap. v8.4: post-fork, sum the weight map in
	// sorted-key order (NormalizeWeightsDeterministic) so the persisted poew:<id>
	// float64 bits — and therefore the AppHash at every epoch boundary — are
	// independent of Go's randomized map-iteration order. The legacy
	// (map-order) sum is non-associative and could split AppHash across honest
	// replicas with ≥3 distinct-magnitude weights; it is retained pre-fork ONLY
	// so v8.2/v8.3 blocks replay byte-identical. Gated like every other v8.x
	// consensus-rule change. See docs/v8.4-PLAN.md / the poe-drift audit.
	var normalized map[string]float64
	if app.postV8_4Fork(height) {
		normalized = poe.NormalizeWeightsDeterministic(rawWeights)
	} else {
		normalized = poe.NormalizeWeights(rawWeights)
	}

	// v8.2: persist the normalized weight set on-chain so a node restart
	// between epoch boundaries does not reset PoEWeight to zero (which
	// would diverge consensus). Pre-fork the call is suppressed so v8.1.x
	// chains and v8.2 pre-activation blocks replay byte-identical — the
	// new poew:* keys only enter the BadgerDB key space (and therefore
	// the AppHash) after the activation block. See docs/v8.2-PLAN.md
	// "Activation-block edge case" for why H_act itself stays pre-fork.
	if app.postV8_2Fork(height) {
		if err := app.badgerStore.SetEpochWeights(uint64(epochNum), normalized); err != nil { // #nosec G115 -- epochNum is non-negative
			app.logger.Error().Err(err).Int64("epoch", epochNum).Msg("persist epoch weights")
			if strictConsensusErrors {
				return fmt.Errorf("persist epoch %d weights: %w", epochNum, err)
			}
		}
	}

	// Update validator PoE weights and buffer PostgreSQL writes
	for _, v := range validators {
		normWeight := normalized[v.ID]
		v.PoEWeight = normWeight

		detail := epochDetails[v.ID]
		detail.CappedWeight = normWeight
		detail.NormalizedWeight = normWeight

		// Buffer epoch score write for Commit
		app.pendingWrites = append(app.pendingWrites, pendingWrite{
			writeType: "epoch_score",
			data:      detail,
		})

		// Buffer validator score update for Commit. The off-chain mirror feeds
		// the REST /v1/agent Accuracy (vote_handler reconstructs an EWMATracker
		// from these fields). Post-fork, source them from the on-chain
		// verdict-correctness EWMA so REST matches the accuracy actually driving
		// quorum weight; pre-fork keep the accept-ratio source. This mirror is
		// read only by REST handlers, never in FinalizeBlock — not a consensus
		// input — but keeping it honest avoids the operator-facing divergence.
		stats := allStats[v.ID]
		var voteCount int64
		var weightedSum, weightDenom float64
		if stats != nil {
			if postV83 {
				weightedSum = stats.EWMAWeightedSum
				weightDenom = stats.EWMAWeightDenom
				voteCount = int64(stats.EWMACount) // #nosec G115 -- non-negative
			} else {
				voteCount = int64(stats.TotalVotes) // #nosec G115 -- vote count fits in int64
				weightedSum = float64(stats.AcceptVotes)
				weightDenom = float64(stats.TotalVotes)
			}
		}

		now := blockTime
		scoreUpdate := &store.ValidatorScore{
			ValidatorID:   v.ID,
			WeightedSum:   weightedSum,
			WeightDenom:   weightDenom,
			VoteCount:     voteCount,
			ExpertiseVec:  []float64{},
			LastActiveTS:  &now,
			CurrentWeight: normWeight,
			UpdatedAt:     blockTime,
		}
		app.pendingWrites = append(app.pendingWrites, pendingWrite{
			writeType: "validator_score",
			data:      scoreUpdate,
		})
	}

	// Publish the per-validator PoE weight gauge from the normalized epoch
	// weights. Process-local (no BadgerDB write, no pendingWrite, no ordering
	// effect) so it stays outside the AppHash path; co-located with EpochCurrent
	// for the same once-per-epoch cadence. Reset-then-repopulate prunes stale
	// series for governance-removed validators.
	metrics.SetPoEWeights(normalized)
	return nil
}

// flushCommitProjection atomically mirrors one finalized block into the serving
// store, retrying only transient SQLite lock failures.
func (app *SageApp) flushCommitProjection(ctx context.Context) []pendingWrite {
	if len(app.pendingWrites) == 0 {
		return nil
	}
	writes := app.pendingWrites
	maxRetries := app.flushMaxRetries
	if maxRetries <= 0 {
		maxRetries = defaultFlushMaxRetries
	}
	var lastErr error
	runProjectionTx := app.offchainStore.RunInTx
	if projectionWritesAgentContacts(writes) {
		runProjectionTx = app.offchainStore.RunInAgentContactTx
	}
	for attempt := 0; attempt < maxRetries; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(1<<uint(attempt-1)) * 100 * time.Millisecond
			if backoff > 5*time.Second {
				backoff = 5 * time.Second
			}
			app.logger.Warn().Int("attempt", attempt+1).Dur("backoff", backoff).Int("count", len(writes)).
				Msg("retrying offchain flush after SQLITE_BUSY")
			time.Sleep(backoff)
		}
		lastErr = runProjectionTx(ctx, func(tx store.OffchainStore) error {
			for _, pw := range writes {
				if payloadErr := validatePendingWritePayload(pw); payloadErr != nil {
					return payloadErr
				}
			}
			apply, claimErr := tx.ClaimProjectionBatch(ctx, app.state.Height, app.state.AppHash)
			if claimErr != nil {
				return claimErr
			}
			if !apply {
				return app.mergeProjectionReplayEnrichment(ctx, tx, writes)
			}
			return app.flushPendingWrites(ctx, tx, writes)
		})
		if lastErr == nil {
			break
		}
		// Only retry on transient lock contention; other errors won't clear by
		// waiting and are better surfaced immediately via the panic below.
		if !strings.Contains(lastErr.Error(), "SQLITE_BUSY") &&
			!strings.Contains(lastErr.Error(), "database is locked") {
			break
		}
	}
	if lastErr != nil {
		app.logger.Error().Err(lastErr).Int("count", len(writes)).Int("attempts", maxRetries).
			Msg("CRITICAL: atomic flush of pending writes failed — halting node to preserve on-chain/offchain consistency")
		panic(fmt.Sprintf(
			"sage: offchain flush failed after %d attempts (%d writes pending): %v — "+
				"consensus cannot advance without offchain commit; fix DB contention and restart to replay this block",
			maxRetries, len(writes), lastErr,
		))
	}
	return writes
}

// Commit persists finalized state.
// THIS is where PostgreSQL writes happen — never in FinalizeBlock.
//
// Ordering is load-bearing: the offchain flush runs BEFORE SaveState so that
// if the flush fails, BadgerDB's recorded height stays behind the block we
// just processed. On restart CometBFT reads the behind height via Info() and
// replays the block, giving FinalizeBlock another chance to populate
// pendingWrites and Commit another chance to flush. Persisting BadgerDB
// first would produce silent on-chain-vs-offchain divergence: ABCI would
// claim it's caught up, CometBFT would skip replay, and the SQLite row
// would be lost forever.
func (app *SageApp) Commit(_ context.Context, req *abcitypes.RequestCommit) (*abcitypes.ResponseCommit, error) {
	ctx := context.Background()
	working := app
	pendingAtomic := app.pendingAppV20Finalize
	if pendingAtomic != nil {
		working = pendingAtomic.app
	} else if app.state != nil && (app.freshGenesisAppVersion >= 20 || app.appV20AppliedHeight > 0 && app.state.Height >= app.appV20AppliedHeight) {
		panic("sage: Commit called without a matching post-app-v20 FinalizeBlock")
	}
	atomicPublished := pendingAtomic == nil
	defer func() {
		if pendingAtomic != nil && !atomicPublished {
			pendingAtomic.store.DiscardConsensusTransaction()
			app.pendingAppV20Finalize = nil
		}
	}()

	// Flush pending writes to the offchain store atomically within a single
	// database transaction. If any write fails, the entire batch rolls back,
	// preventing partial state divergence between BadgerDB and the query layer.
	//
	// Retry on SQLITE_BUSY with exponential backoff capped at 5s per attempt.
	// The SQLite driver's busy_timeout (15s per statement) already absorbs
	// short contention windows; this budget handles sustained lock contention
	// across the whole batch. On exhaustion we panic rather than silently
	// drop: consensus has already committed these writes on-chain, so losing
	// them from the offchain store would produce divergence the read API
	// cannot detect.
	// flushedWrites survives the pendingWrites nil-out below so the sync
	// notifier at the Commit tail can filter what is durably present. On an
	// exact block replay the projection receipt may skip an already-committed
	// batch; retaining this list still lets the post-Badger notifier re-fire its
	// idempotent enqueue after the original process died before reaching it. A
	// flush failure panics before the tail, so this never reports missing writes.
	var flushedWrites []pendingWrite
	flushAndStageState := func() error {
		flushedWrites = working.flushCommitProjection(ctx)
		if pendingAtomic != nil {
			runAppV20CommitBoundaryHook(AppV20CommitAfterOffchainFlush)
		}
		working.pendingWrites = nil

		// Save state to BadgerDB only after the offchain flush has succeeded.
		if err := SaveState(working.badgerStore, working.state); err != nil {
			working.logger.Error().Err(err).Int64("height", working.state.Height).
				Msg("CRITICAL: durable consensus-state commit failed — halting before reporting Commit success")
			panic(fmt.Sprintf(
				"sage: durable consensus-state commit failed at height %d: %v — "+
					"the node cannot report ABCI Commit success; repair storage and restart so CometBFT can replay safely",
				working.state.Height, err,
			))
		}
		return nil
	}

	if pendingAtomic != nil {
		// The speculative transaction below changes the Badger view observed by
		// Query, CheckTx, and REST authorization helpers. The store first takes
		// federation/domain publication leases, then acquires runtimeViewMu before
		// the offchain projection flush. It holds the same boundary through the
		// Badger transaction and in-memory swap, keeping fork/runtime readers
		// coherent. SQL is a separate durability domain, so app-v23 serving paths
		// also require ValidateMemoryProjection before disclosing content; that
		// exact canonical match closes both an already-entered request and a
		// crash after SQL commit. This domain -> runtime order also avoids the
		// inverse-order deadlocks a runtime-first Commit would create with
		// bounded federation readers.
		err := pendingAtomic.store.CommitConsensusTransactionWithPublication(
			func() func() {
				app.runtimeViewMu.Lock()
				return app.runtimeViewMu.Unlock
			},
			flushAndStageState,
			func() {
				runAppV20CommitBoundaryHook(AppV20CommitAfterBadgerSync)
				working.SuppCache.commitConsumed()
				app.publishAppV20FinalizeLocked(working)
				app.pendingWrites = nil
				app.pendingAppV20Finalize = nil
				atomicPublished = true
			},
		)
		if err != nil {
			working.logger.Error().Err(err).Int64("height", working.state.Height).
				Msg("CRITICAL: app-v20 FinalizeBlock transaction commit failed — halting")
			panic(fmt.Sprintf(
				"sage: app-v20 atomic FinalizeBlock commit failed at height %d: %v — repair storage and restart",
				working.state.Height, err,
			))
		}
	} else {
		if err := flushAndStageState(); err != nil {
			panic(fmt.Sprintf("sage: legacy Commit projection failed: %v", err))
		}
	}
	app.requestMemoryTaintMirrorRefresh()
	app.flushAppV30TaintEvidenceReleases()

	// v7.5 snapshot scheduler: post-SaveState is the only point where
	// BadgerDB + SQLite + CometBFT-state-as-of-this-height are mutually
	// consistent. Tick is fast (mutex + decision); any actual disk work
	// runs on its own goroutine so Commit returns promptly.
	if app.snapshotScheduler != nil {
		app.snapshotScheduler.Tick(app.state.Height, app.state.AppHash)
	}

	// An app-v24 memory-hash reanchor may turn a previously quarantined SQL row
	// canonical. Refresh the process-local serving audit only after both
	// durability domains have committed. The callback is intentionally just a
	// scheduler nudge; SQL inventory remains entirely off the consensus path.
	// Recover here because a faulty local integration must never turn an
	// already-durable governance vote into an ABCI/HTTP error.
	if working.canonicalProjectionAuditNeeded {
		working.canonicalProjectionAuditNeeded = false
		if notify := app.canonicalProjectionAuditNotifier.Load(); notify != nil {
			func() {
				defer func() {
					if recovered := recover(); recovered != nil {
						app.logger.Error().
							Interface("panic", recovered).
							Msg("canonical memory projection audit notifier panicked after commit")
					}
				}()
				(*notify)()
			}()
		}
	}

	// v11.5 domain-sync watcher: report this block's committed memory IDs,
	// post-flush and post-SaveState. status_update -> committed is the single
	// choke point for every commit transition (quorum path + co-commit
	// mirror), so filtering the just-flushed writes catches them all. A block
	// replay after a flush panic legitimately re-fires this — the watcher's
	// enqueue is INSERT OR IGNORE idempotent by design.
	if notify := app.syncNotifier.Load(); notify != nil {
		var committed []string
		for _, pw := range flushedWrites {
			if pw.writeType != "status_update" {
				continue
			}
			if su, ok := pw.data.(*statusUpdate); ok && su.Status == memory.StatusCommitted {
				committed = append(committed, su.MemoryID)
			}
		}
		if len(committed) > 0 {
			fn := *notify
			go fn(committed)
		}
	}

	// Ask CometBFT to prune blocks older than the retain window (issue #40).
	// RetainHeight is advisory and LOCAL — it never enters the AppHash, so a
	// node may prune (or not) independently of its peers. 0 means keep
	// everything, which is also the pre-config default.
	var retainHeight int64
	if app.retainBlocks > 0 && app.state.Height > app.retainBlocks {
		retainHeight = app.state.Height - app.retainBlocks
	}

	return &abcitypes.ResponseCommit{RetainHeight: retainHeight}, nil
}

// projectionWritesAgentContacts reports whether one atomic off-chain mirror
// batch can change the peer-visible agent identity/availability projection.
// Keep this deliberately narrow: unrelated consensus projection traffic must
// not wait behind a slow federated contact reader.
func projectionWritesAgentContacts(writes []pendingWrite) bool {
	for _, pw := range writes {
		switch pw.writeType {
		case "agent_register", "agent_update", "agent_permission":
			return true
		}
	}
	return false
}

// SetRetainBlocks configures the block-retention window Commit reports to
// CometBFT via ResponseCommit.RetainHeight: blocks older than the most recent
// n are eligible for pruning from the blockstore. n <= 0 disables pruning
// (retain everything). Local node policy only — never consensus state. Call
// before the node starts; it is not synchronized against a running Commit.
func (app *SageApp) SetRetainBlocks(n int64) {
	if n < 0 {
		n = 0
	}
	app.retainBlocks = n
}

// SetSyncNotifier installs the domain-sync commit hook (see the field doc).
// nil disables the nudge (the drainer's poll scan still syncs). Safe to call
// concurrently with Commit: the store is an atomic.Pointer, so the install is
// race-free even when the consensus loop is already running.
func (app *SageApp) SetSyncNotifier(fn func([]string)) {
	if fn == nil {
		app.syncNotifier.Store(nil)
		return
	}
	app.syncNotifier.Store(&fn)
}

// SetCanonicalProjectionAuditNotifier installs the app-v24 reanchor Commit-tail
// hook (see the field doc). nil disables the best-effort refresh. Safe to call
// concurrently with Commit; the notifier must enqueue process-local work and
// must never feed SQL-derived data back into consensus.
func (app *SageApp) SetCanonicalProjectionAuditNotifier(fn func()) {
	if fn == nil {
		app.canonicalProjectionAuditNotifier.Store(nil)
		return
	}
	app.canonicalProjectionAuditNotifier.Store(&fn)
}

// flushPendingWrites executes all buffered writes against the given store (which
// may be a transaction-scoped store). Returns the first error encountered,
// causing the wrapping transaction to roll back.
func validatePendingWritePayload(pw pendingWrite) error { //nolint:cyclop // exhaustive protocol-to-store type matrix
	valid := false
	switch pw.writeType {
	case "memory":
		v, ok := pw.data.(*memory.MemoryRecord)
		valid = ok && v != nil
	case "memory_tags":
		v, ok := pw.data.(*memoryTagsData)
		valid = ok && v != nil
	case "triples":
		v, ok := pw.data.(*triplesData)
		valid = ok && v != nil
	case "challenge":
		v, ok := pw.data.(*store.ChallengeEntry)
		valid = ok && v != nil
	case "vote":
		v, ok := pw.data.(*store.ValidationVote)
		valid = ok && v != nil
	case "corroborate":
		v, ok := pw.data.(*store.Corroboration)
		valid = ok && v != nil
	case "epoch_score":
		v, ok := pw.data.(*store.EpochScore)
		valid = ok && v != nil
	case "validator_score":
		v, ok := pw.data.(*store.ValidatorScore)
		valid = ok && v != nil
	case "status_update":
		v, ok := pw.data.(*statusUpdate)
		valid = ok && v != nil
	case "access_grant":
		v, ok := pw.data.(*store.AccessGrantEntry)
		valid = ok && v != nil
	case "access_request":
		v, ok := pw.data.(*store.AccessRequestEntry)
		valid = ok && v != nil
	case "access_revoke":
		v, ok := pw.data.(*accessRevokeData)
		valid = ok && v != nil
	case "access_log":
		v, ok := pw.data.(*store.AccessLogEntry)
		valid = ok && v != nil
	case "domain_register":
		v, ok := pw.data.(*store.DomainEntry)
		valid = ok && v != nil
	case "access_request_status":
		v, ok := pw.data.(*accessRequestStatusUpdate)
		valid = ok && v != nil
	case "org_register":
		v, ok := pw.data.(*store.OrgEntry)
		valid = ok && v != nil
	case "org_member":
		v, ok := pw.data.(*store.OrgMemberEntry)
		valid = ok && v != nil
	case "org_member_remove":
		v, ok := pw.data.(*orgMemberRemoveData)
		valid = ok && v != nil
	case "org_member_clearance":
		v, ok := pw.data.(*orgClearanceData)
		valid = ok && v != nil
	case "federation":
		v, ok := pw.data.(*store.FederationEntry)
		valid = ok && v != nil
	case "federation_approve":
		v, ok := pw.data.(*federationApproveData)
		valid = ok && v != nil
	case "federation_revoke":
		v, ok := pw.data.(*federationRevokeData)
		valid = ok && v != nil
	case "mem_classification":
		v, ok := pw.data.(*memClassificationData)
		valid = ok && v != nil
	case "dept_register":
		v, ok := pw.data.(*store.DeptEntry)
		valid = ok && v != nil
	case "dept_member":
		v, ok := pw.data.(*store.DeptMemberEntry)
		valid = ok && v != nil
	case "dept_member_remove":
		v, ok := pw.data.(*deptMemberRemoveData)
		valid = ok && v != nil
	case "agent_register":
		v, ok := pw.data.(*store.AgentEntry)
		valid = ok && v != nil
	case "agent_update":
		v, ok := pw.data.(*agentUpdateData)
		valid = ok && v != nil
	case "agent_permission":
		v, ok := pw.data.(*agentPermissionData)
		valid = ok && v != nil
	case "memory_reassign":
		v, ok := pw.data.(*memoryReassignData)
		valid = ok && v != nil
	case "gov_proposal":
		_, valid = pw.data.(govProposalData)
	case "gov_vote":
		_, valid = pw.data.(govVoteData)
	case "gov_status_update":
		_, valid = pw.data.(govStatusUpdateData)
	default:
		return fmt.Errorf("unknown pending-write type %q", pw.writeType)
	}
	if !valid {
		return fmt.Errorf("pending-write type %q has invalid payload %T", pw.writeType, pw.data)
	}
	return nil
}

// mergeProjectionReplayEnrichment is the only write path reachable after an
// exact block receipt already exists. A cluster's validators share PostgreSQL,
// but only the REST receiver has process-local SupplementaryCache data. The
// receipt winner may therefore have written a bare memory. Let a later receiver
// fill immutable/off-consensus memory enrichment and exact-unique triples while
// keeping lifecycle status, timestamps, access logs, governance, and every
// other historical sink structurally unreachable from this branch.
func projectionReplayEnrichmentAllowed(writeType string) bool {
	return writeType == "memory" || writeType == "triples"
}

func (app *SageApp) mergeProjectionReplayEnrichment(ctx context.Context, s store.OffchainStore, writes []pendingWrite) error {
	postgres, ok := s.(*store.PostgresStore)
	if !ok {
		return nil
	}
	for _, pw := range writes {
		if !projectionReplayEnrichmentAllowed(pw.writeType) {
			continue
		}
		var err error
		switch pw.writeType {
		case "memory":
			err = postgres.MergeProjectionSupplementary(ctx, pw.data.(*memory.MemoryRecord))
		case "triples":
			d := pw.data.(*triplesData)
			err = postgres.InsertTriples(ctx, d.MemoryID, d.Triples)
		default:
			return fmt.Errorf("replay enrichment allowlist has no handler for %q", pw.writeType)
		}
		if err != nil {
			return fmt.Errorf("merge replay enrichment %s: %w", pw.writeType, err)
		}
	}
	return nil
}

func (app *SageApp) flushPendingWrites(ctx context.Context, s store.OffchainStore, writes []pendingWrite) error {
	for _, pw := range writes {
		if err := validatePendingWritePayload(pw); err != nil {
			return err
		}
		var err error
		switch pw.writeType {
		case "memory":
			if record, ok := pw.data.(*memory.MemoryRecord); ok {
				err = s.InsertMemory(ctx, record)
			}
		case "memory_tags":
			if tags, ok := pw.data.(*memoryTagsData); ok {
				err = s.SetTags(ctx, tags.MemoryID, tags.Tags)
			}
		case "triples":
			if td, ok := pw.data.(*triplesData); ok {
				err = s.InsertTriples(ctx, td.MemoryID, td.Triples)
			}
		case "challenge":
			if ch, ok := pw.data.(*store.ChallengeEntry); ok {
				err = s.InsertChallenge(ctx, ch)
			}
		case "vote":
			if vote, ok := pw.data.(*store.ValidationVote); ok {
				err = s.InsertVote(ctx, vote)
			}
		case "corroborate":
			if corr, ok := pw.data.(*store.Corroboration); ok {
				err = s.InsertCorroboration(ctx, corr)
			}
		case "epoch_score":
			if epoch, ok := pw.data.(*store.EpochScore); ok {
				err = s.InsertEpochScore(ctx, epoch)
			}
		case "validator_score":
			if score, ok := pw.data.(*store.ValidatorScore); ok {
				err = s.UpdateScore(ctx, score)
			}
		case "status_update":
			if su, ok := pw.data.(*statusUpdate); ok {
				var writeErr error
				if su.Status == memory.StatusChallenged {
					// app-v17 park: reflect the disputed status AND the C-D3
					// challenge-execution height + measured quorum in the SQLite
					// mirror, so ResolveChallengedMemories can leave the live dispute
					// alone and the dashboard can show the quorum. disputed_height/
					// disputed_quorum are SQLite-only columns; a non-SQLite mirror
					// (Postgres) falls back to a plain status update so the row still
					// reads 'challenged'.
					if sq, isSQLite := s.(*store.SQLiteStore); isSQLite {
						writeErr = sq.MarkDisputed(ctx, su.MemoryID, su.DisputedHeight, int(su.DisputedQuorum), su.At)
					} else {
						writeErr = s.UpdateStatus(ctx, su.MemoryID, su.Status, su.At)
					}
				} else {
					writeErr = s.UpdateStatus(ctx, su.MemoryID, su.Status, su.At)
				}
				if writeErr != nil {
					err = writeErr
				} else {
					app.logger.Info().
						Str("memory_id", su.MemoryID).
						Str("status", string(su.Status)).
						Msg("memory status updated")
				}
			}
		case "access_grant":
			if grant, ok := pw.data.(*store.AccessGrantEntry); ok {
				err = s.InsertAccessGrant(ctx, grant)
			}
		case "access_request":
			if req, ok := pw.data.(*store.AccessRequestEntry); ok {
				err = s.InsertAccessRequest(ctx, req)
			}
		case "access_revoke":
			if revoke, ok := pw.data.(*accessRevokeData); ok {
				err = s.RevokeGrant(ctx, revoke.Domain, revoke.GranteeID, revoke.Height)
			}
		case "access_log":
			if logEntry, ok := pw.data.(*store.AccessLogEntry); ok {
				err = s.InsertAccessLog(ctx, logEntry)
			}
		case "domain_register":
			if domain, ok := pw.data.(*store.DomainEntry); ok {
				err = s.InsertDomain(ctx, domain)
			}
		case "access_request_status":
			if ars, ok := pw.data.(*accessRequestStatusUpdate); ok {
				err = s.UpdateAccessRequestStatus(ctx, ars.RequestID, ars.Status, ars.Height)
			}
		case "org_register":
			if org, ok := pw.data.(*store.OrgEntry); ok {
				err = s.InsertOrg(ctx, org)
			}
		case "org_member":
			if member, ok := pw.data.(*store.OrgMemberEntry); ok {
				err = s.InsertOrgMember(ctx, member)
			}
		case "org_member_remove":
			if d, ok := pw.data.(*orgMemberRemoveData); ok {
				err = s.RemoveOrgMember(ctx, d.OrgID, d.AgentID, d.Height)
			}
		case "org_member_clearance":
			if d, ok := pw.data.(*orgClearanceData); ok {
				err = s.UpdateMemberClearance(ctx, d.OrgID, d.AgentID, d.Clearance)
			}
		case "federation":
			if fed, ok := pw.data.(*store.FederationEntry); ok {
				err = s.InsertFederation(ctx, fed)
			}
		case "federation_approve":
			if d, ok := pw.data.(*federationApproveData); ok {
				err = s.ApproveFederation(ctx, d.FederationID, d.Height)
			}
		case "federation_revoke":
			if d, ok := pw.data.(*federationRevokeData); ok {
				err = s.RevokeFederation(ctx, d.FederationID, d.Height)
			}
		case "mem_classification":
			if d, ok := pw.data.(*memClassificationData); ok {
				err = s.UpdateMemoryClassification(ctx, d.MemoryID, d.Classification)
			}
		case "dept_register":
			if dept, ok := pw.data.(*store.DeptEntry); ok {
				err = s.InsertDept(ctx, dept)
			}
		case "dept_member":
			if member, ok := pw.data.(*store.DeptMemberEntry); ok {
				err = s.InsertDeptMember(ctx, member)
			}
		case "dept_member_remove":
			if d, ok := pw.data.(*deptMemberRemoveData); ok {
				err = s.RemoveDeptMember(ctx, d.OrgID, d.DeptID, d.AgentID, d.Height)
			}
		case "agent_register":
			if agent, ok := pw.data.(*store.AgentEntry); ok {
				// Try to create; only a verified existing row may take the
				// idempotent update path. Treating an arbitrary insert failure as
				// "already exists" can commit a projection receipt after writing
				// nothing (and hides the original storage error).
				createErr := s.CreateAgent(ctx, agent)
				if createErr != nil {
					existing, lookupErr := s.GetAgent(ctx, agent.AgentID)
					switch {
					case lookupErr != nil:
						err = fmt.Errorf("create agent failed and existence lookup failed: %w", errors.Join(createErr, lookupErr))
					case existing == nil:
						err = createErr
					default:
						err = s.UpdateAgent(ctx, agent)
						if err == nil && agent.Status != "" {
							// A signed idempotent registration is also the explicit
							// retry path for a Root-rejected pending identity. UpdateAgent
							// intentionally preserves lifecycle columns, so restore the
							// projected status separately in this same transaction. Both
							// SQLite and PostgreSQL clear removed_at when status becomes
							// active, making the identity visible for a fresh review without
							// rewriting its immutable on-chain registration.
							err = s.UpdateAgentStatus(ctx, agent.AgentID, agent.Status)
						}
					}
				}
			}
		case "agent_update":
			if d, ok := pw.data.(*agentUpdateData); ok {
				existing, getErr := s.GetAgent(ctx, d.AgentID)
				switch {
				case getErr != nil:
					err = fmt.Errorf("get agent %s for update: %w", d.AgentID, getErr)
				case existing == nil:
					err = fmt.Errorf("agent %s is missing from offchain store during update", d.AgentID)
				default:
					existing.Name = d.Name
					existing.BootBio = d.BootBio
					err = s.UpdateAgent(ctx, existing)
				}
			}
		case "agent_permission":
			if d, ok := pw.data.(*agentPermissionData); ok {
				existing, getErr := s.GetAgent(ctx, d.AgentID)
				if getErr == nil && existing != nil {
					existing.Clearance = d.Clearance
					existing.DomainAccess = d.DomainAccess
					existing.VisibleAgents = d.VisibleAgents
					existing.Capabilities = d.Capabilities
					if d.OrgID != "" {
						existing.OrgID = d.OrgID
					}
					if d.DeptID != "" {
						existing.DeptID = d.DeptID
					}
					err = s.UpdateAgent(ctx, existing)
				} else {
					// Agent exists on-chain but not in SQLite — create it so permissions persist
					now := time.Now()
					agent := &store.AgentEntry{
						AgentID:       d.AgentID,
						Clearance:     d.Clearance,
						DomainAccess:  d.DomainAccess,
						VisibleAgents: d.VisibleAgents,
						Capabilities:  d.Capabilities,
						OrgID:         d.OrgID,
						DeptID:        d.DeptID,
						Status:        "active",
						CreatedAt:     now,
						FirstSeen:     &now,
					}
					if createErr := s.CreateAgent(ctx, agent); createErr != nil {
						if getErr != nil {
							createErr = errors.Join(getErr, createErr)
						}
						err = fmt.Errorf("agent %s not in offchain store and create failed: %w", shortConsensusID(d.AgentID), createErr)
					} else {
						app.logger.Info().Str("agent_id", shortConsensusID(d.AgentID)).Msg("created offchain agent record for permission sync")
					}
				}
			}
		case "memory_reassign":
			if d, ok := pw.data.(*memoryReassignData); ok {
				count, reassignErr := s.ReassignMemories(ctx, d.SourceAgentID, d.TargetAgentID)
				if reassignErr != nil {
					err = reassignErr
				} else {
					app.logger.Info().
						Str("source", shortConsensusID(d.SourceAgentID)).
						Str("target", shortConsensusID(d.TargetAgentID)).
						Int64("count", count).
						Msg("memories reassigned in offchain store")
				}
			}
		case "gov_proposal":
			if d, ok := pw.data.(govProposalData); ok {
				err = s.InsertGovProposal(ctx, &store.GovProposal{
					ProposalID:    d.ProposalID,
					Operation:     d.Operation,
					TargetAgentID: d.TargetID,
					TargetPower:   d.TargetPower,
					ProposerID:    d.ProposerID,
					Status:        d.Status,
					CreatedHeight: d.CreatedHeight,
					ExpiryHeight:  d.ExpiryHeight,
					Reason:        d.Reason,
				})
			}
		case "gov_vote":
			if d, ok := pw.data.(govVoteData); ok {
				err = s.InsertGovVote(ctx, &store.GovVote{
					ProposalID:  d.ProposalID,
					ValidatorID: d.ValidatorID,
					Decision:    d.Decision,
					Height:      d.Height,
				})
			}
		case "gov_status_update":
			if d, ok := pw.data.(govStatusUpdateData); ok {
				var execHeight *int64
				if d.ExecutedHeight > 0 {
					execHeight = &d.ExecutedHeight
				}
				err = s.UpdateGovProposalStatus(ctx, d.ProposalID, d.Status, execHeight)
			}
		}
		if err != nil {
			return fmt.Errorf("flush %s: %w", pw.writeType, err)
		}
	}
	return nil
}

// isAuthenticatedAppV20BootstrapProposal recognizes the one pre-activation
// transaction that is authorized to switch the chain onto the v20 ceremony.
// It is deliberately stricter than a syntactic target-20 check: a forged raw
// transaction must not censor otherwise-valid legacy traffic. Every input is
// deterministic consensus state or the proposed block tuple; no wall clock or
// process-local expected-domain setting is consulted.
func (app *SageApp) isAuthenticatedAppV20BootstrapProposal(rawTx []byte, height int64, blockTime time.Time) bool {
	parsed, err := tx.DecodeTx(rawTx)
	if err != nil || parsed.Type != tx.TxTypeUpgradePropose || parsed.UpgradePropose == nil ||
		!isAppV20CeremonyUpgrade(parsed.UpgradePropose.Name, parsed.UpgradePropose.TargetAppVersion, parsed.UpgradePropose.GovernanceDomain) {
		return false
	}
	if app.currentAppVersion() != 19 || parsed.UpgradePropose.Name != appV20UpgradeName {
		return false
	}
	canonical, err := tx.EncodeTx(parsed)
	if err != nil || !bytes.Equal(canonical, rawTx) {
		return false
	}
	if !isCanonicalAppV20CeremonyDomain(parsed.UpgradePropose.GovernanceDomain) {
		return false
	}
	if resourceErr := validateAppV20TxResources(parsed); resourceErr != nil {
		return false
	}
	valid, err := tx.VerifyTx(parsed)
	if err != nil || !valid || parsed.Nonce == 0 {
		return false
	}
	proposerID := auth.PublicKeyToAgentID(parsed.PublicKey)
	currentNonce, err := app.badgerStore.GetNonce(proposerID)
	if err != nil || (currentNonce > 0 && parsed.Nonce <= currentNonce) {
		return false
	}
	if _, identityErr := verifyAgentIdentity(parsed); identityErr != nil {
		return false
	}
	if app.postAppV17Rules(height) {
		if proofErr := app.enforceDelegatedAgentProofForFork(
			parsed, blockTime, false,
			false, app.postAppV22Rules(height), app.postAppV23Rules(height), app.postAppV27Rules(height), app.postAppV30Fork(height),
		); proofErr != nil {
			return false
		}
	}
	proposer, err := app.badgerStore.GetRegisteredAgent(proposerID)
	if err != nil || proposer == nil || proposer.Role != "admin" {
		return false
	}
	if err := app.govEngine.CheckProposerEligibility(proposerID, height); err != nil {
		return false
	}
	if plan, err := app.badgerStore.GetUpgradePlan(); err == nil && plan != nil {
		return false
	} else if err != nil && !errors.Is(err, store.ErrNoUpgradePlan) {
		return false
	}
	return app.appV20AuthenticatedProposalReadiness() == nil
}

// PrepareProposal is historical pass-through before app-v20 except for an
// authenticated target-20 bootstrap, which must be isolated into its own block
// so ordinary mempool traffic cannot make the ceremony transaction self-reject.
// After ceremony state exists, it applies the global block budget required by
// the single-transaction finalize path; governance and ordinary transactions
// may safely coexist there.
func (app *SageApp) PrepareProposal(_ context.Context, req *abcitypes.RequestPrepareProposal) (*abcitypes.ResponsePrepareProposal, error) {
	if app.requiresAppV20StrictRulesAt(req.Height) {
		// Seat bounded stale entries even when their static fields violate a
		// v20 limit. FinalizeBlock returns deterministic Code 111 before any
		// mutation, and Comet removes every transaction present in a committed
		// block regardless of its result code. Filtering here would leave an
		// entry admitted before the ceremony in the mempool forever when an
		// external Comet operator disabled recheck.
		selected := prepareAppV20Proposal(req.Txs, req.MaxTxBytes)
		selected, err := app.selectAppV30Proposal(selected, req.Height)
		if err != nil {
			return nil, err
		}
		return &abcitypes.ResponsePrepareProposal{Txs: selected}, nil
	}
	recognizedButUnfit := make(map[int]struct{})
	for i, rawTx := range req.Txs {
		if app.isAuthenticatedAppV20BootstrapProposal(rawTx, req.Height, req.Time) {
			selected := prepareAppV20Proposal([][]byte{rawTx}, req.MaxTxBytes)
			if len(selected) == 1 {
				return &abcitypes.ResponsePrepareProposal{Txs: selected}, nil
			}
			recognizedButUnfit[i] = struct{}{}
		}
	}
	if len(recognizedButUnfit) > 0 {
		// A recognized ceremony transaction that cannot fit MaxTxBytes must not
		// produce empty proposals forever. Exclude it (a mixed proposal would be
		// rejected by peers) and byte-pack ordinary traffic that does fit.
		return &abcitypes.ResponsePrepareProposal{
			Txs: prepareProposalExcludingIndexes(req.Txs, recognizedButUnfit, req.MaxTxBytes),
		}, nil
	}
	return &abcitypes.ResponsePrepareProposal{Txs: req.Txs}, nil
}

// ProcessProposal enforces the dedicated authenticated-bootstrap block on every
// validator, then mirrors the app-v20 global atomic budget so a Byzantine
// proposer cannot defer an oversized-block failure to FinalizeBlock. Invalid or
// forged raw target-20 transactions retain legacy mixed-block behavior.
func (app *SageApp) ProcessProposal(_ context.Context, req *abcitypes.RequestProcessProposal) (*abcitypes.ResponseProcessProposal, error) {
	// app-v26 extends AccessGroupMutate in place. A v25 validator rejects the
	// appended member_authority bytes as trailing data while a v26 validator can
	// decode them. CheckTx keeps the extended form out of an honest proposer's
	// mempool, but proposal validation is the consensus boundary: a stale or
	// Byzantine proposer can supply arbitrary raw transactions without passing
	// this node's CheckTx. Reject that mixed interpretation through activation
	// height H; H+1 is the first height where every validator may interpret the
	// appended field under app-v26 rules.
	if !app.postAppV26Fork(req.Height) {
		for _, rawTx := range req.Txs {
			parsedTx, decodeErr := tx.DecodeTx(rawTx)
			if decodeErr == nil {
				switch parsedTx.Type {
				case tx.TxTypeAccessGroupMutate:
					if parsedTx.AccessGroupMutate != nil &&
						parsedTx.AccessGroupMutate.MemberAuthority != "" {
						return &abcitypes.ResponseProcessProposal{Status: abcitypes.ResponseProcessProposal_REJECT}, nil
					}
				case tx.TxTypeDomainReassign:
					if parsedTx.DomainReassign != nil &&
						parsedTx.DomainReassign.ExpectedOwnerID != "" {
						return &abcitypes.ResponseProcessProposal{Status: abcitypes.ResponseProcessProposal_REJECT}, nil
					}
				}
			}
		}
	}

	strictV20Rules := app.requiresAppV20StrictRulesAt(req.Height)
	if !strictV20Rules && len(req.Txs) > 1 {
		for _, rawTx := range req.Txs {
			if app.isAuthenticatedAppV20BootstrapProposal(rawTx, req.Height, req.Time) {
				return &abcitypes.ResponseProcessProposal{Status: abcitypes.ResponseProcessProposal_REJECT}, nil
			}
		}
	}
	if strictV20Rules {
		if !validateAppV20Proposal(req.Txs) {
			return &abcitypes.ResponseProcessProposal{Status: abcitypes.ResponseProcessProposal_REJECT}, nil
		}
	}
	if app.postAppV30Fork(req.Height) {
		if _, err := app.appV30BlockGeneratedWriteEstimate(req.Txs, req.Height); err != nil {
			if !errors.Is(err, errAppV30GeneratedWriteBudgetExceeded) && !errors.Is(err, errAppV30TaintWorkLimitExceeded) {
				return nil, err
			}
			return &abcitypes.ResponseProcessProposal{Status: abcitypes.ResponseProcessProposal_REJECT}, nil
		}
	}
	return &abcitypes.ResponseProcessProposal{Status: abcitypes.ResponseProcessProposal_ACCEPT}, nil
}

// Query handles ABCI queries.
func (app *SageApp) Query(_ context.Context, req *abcitypes.RequestQuery) (*abcitypes.ResponseQuery, error) {
	app.runtimeViewMu.RLock()
	defer app.runtimeViewMu.RUnlock()

	switch req.Path {
	case "/status":
		return &abcitypes.ResponseQuery{
			Code:  0,
			Value: []byte(fmt.Sprintf(`{"height":%d,"epoch":%d}`, app.state.Height, app.state.EpochNum)),
		}, nil
	case "/appv23/root":
		root, err := app.badgerStore.GetAppV23Root()
		if err != nil {
			return &abcitypes.ResponseQuery{Code: 1, Log: "current CEREBRUM Root state unavailable"}, nil
		}
		if root == nil || strings.TrimSpace(root.CredentialID) == "" {
			return &abcitypes.ResponseQuery{Code: 1, Log: "current CEREBRUM Root is not established"}, nil
		}
		// Root identity and its forward-only history are public consensus
		// metadata. Return the complete semantic identity needed by clients
		// and state-sync release gates without exposing local key material or
		// treating Root as an ordinary agent.
		value, err := json.Marshal(struct {
			PrincipalID   string `json:"principal_id"`
			CredentialID  string `json:"credential_id"`
			Generation    uint64 `json:"generation"`
			HistoryDigest string `json:"history_digest"`
		}{
			PrincipalID: root.PrincipalID, CredentialID: root.CredentialID,
			Generation: root.Generation, HistoryDigest: root.HistoryDigest,
		})
		if err != nil {
			return &abcitypes.ResponseQuery{Code: 1, Log: "encode current CEREBRUM Root state"}, nil
		}
		return &abcitypes.ResponseQuery{Code: 0, Value: value}, nil
	case "/upgrade/lineage":
		status, err := app.legacyUpgradeLineageStatus()
		if err != nil {
			return &abcitypes.ResponseQuery{Code: 1, Log: "upgrade lineage unavailable: " + err.Error()}, nil
		}
		value, err := json.Marshal(status)
		if err != nil {
			return &abcitypes.ResponseQuery{Code: 1, Log: "encode upgrade lineage status"}, nil
		}
		return &abcitypes.ResponseQuery{Code: 0, Value: value}, nil
	case "/upgrade/governance-status":
		status, err := app.buildUpgradeGovernanceStatus()
		if err != nil {
			return &abcitypes.ResponseQuery{Code: 1, Log: "upgrade governance status unavailable: " + err.Error()}, nil
		}
		value, err := json.Marshal(status)
		if err != nil {
			return &abcitypes.ResponseQuery{Code: 1, Log: "encode upgrade governance status"}, nil
		}
		return &abcitypes.ResponseQuery{Code: 0, Value: value}, nil
	default:
		return &abcitypes.ResponseQuery{Code: 1, Log: "unknown query path"}, nil
	}
}

// ListSnapshots deliberately advertises no network snapshots. The existing
// internal/snapshot bundle contains private local material and is not an ABCI
// payload; state sync stays disabled until a consensus-only format exists.
func (app *SageApp) ListSnapshots(_ context.Context, req *abcitypes.RequestListSnapshots) (*abcitypes.ResponseListSnapshots, error) {
	return &abcitypes.ResponseListSnapshots{}, nil
}

// OfferSnapshot rejects while network-safe state sync is unimplemented.
func (app *SageApp) OfferSnapshot(_ context.Context, req *abcitypes.RequestOfferSnapshot) (*abcitypes.ResponseOfferSnapshot, error) {
	return &abcitypes.ResponseOfferSnapshot{Result: abcitypes.ResponseOfferSnapshot_REJECT}, nil
}

// LoadSnapshotChunk returns no local rollback-bundle bytes over the network.
func (app *SageApp) LoadSnapshotChunk(_ context.Context, req *abcitypes.RequestLoadSnapshotChunk) (*abcitypes.ResponseLoadSnapshotChunk, error) {
	return &abcitypes.ResponseLoadSnapshotChunk{}, nil
}

// ApplySnapshotChunk aborts while network-safe state sync is unimplemented.
func (app *SageApp) ApplySnapshotChunk(_ context.Context, req *abcitypes.RequestApplySnapshotChunk) (*abcitypes.ResponseApplySnapshotChunk, error) {
	return &abcitypes.ResponseApplySnapshotChunk{Result: abcitypes.ResponseApplySnapshotChunk_ABORT}, nil
}

// ExtendVote is not used in Phase 1.
func (app *SageApp) ExtendVote(_ context.Context, req *abcitypes.RequestExtendVote) (*abcitypes.ResponseExtendVote, error) {
	return &abcitypes.ResponseExtendVote{}, nil
}

// VerifyVoteExtension is not used in Phase 1.
func (app *SageApp) VerifyVoteExtension(_ context.Context, req *abcitypes.RequestVerifyVoteExtension) (*abcitypes.ResponseVerifyVoteExtension, error) {
	return &abcitypes.ResponseVerifyVoteExtension{Status: abcitypes.ResponseVerifyVoteExtension_ACCEPT}, nil
}

// Close cleans up resources.
func (app *SageApp) Close() error {
	if err := app.CloseConsensusState(); err != nil {
		return err
	}
	offchainErr := app.offchainStore.Close()
	if app.taintEvidenceStore != nil {
		if _, sameAsOffchain := app.offchainStore.(store.TaintEvidenceStore); !sameAsOffchain {
			closer, ok := app.taintEvidenceStore.(interface{ Close() error })
			if ok {
				if evidenceErr := closer.Close(); evidenceErr != nil {
					return errors.Join(offchainErr, evidenceErr)
				}
			}
		}
	}
	return offchainErr
}

// CloseConsensusState closes only bundle-owned consensus storage. Boot state
// sync uses this while replacing a complete SageApp graph; the off-chain
// projection is process-owned and must remain open for the replacement bundle.
func (app *SageApp) CloseConsensusState() error {
	if err := app.stopMemoryTaintMirrorWorker(); err != nil {
		return err
	}
	if app.pendingAppV20Finalize != nil {
		app.pendingAppV20Finalize.store.DiscardConsensusTransaction()
		app.pendingAppV20Finalize = nil
	}
	return app.badgerStore.CloseBadger()
}

// GetOffchainStore returns the off-chain store for REST handlers.
func (app *SageApp) GetOffchainStore() store.OffchainStore {
	return app.offchainStore
}

// GetTaintEvidenceStore returns the node-local encrypted evidence store. It is
// independent of the consensus projection and may be SQLite even when the
// projection is PostgreSQL.
func (app *SageApp) GetTaintEvidenceStore() store.TaintEvidenceStore {
	return app.taintEvidenceStore
}

// GetPostgresStore returns the postgres store for backward compatibility.
// Returns nil if the off-chain store is not a PostgresStore.
func (app *SageApp) GetPostgresStore() *store.PostgresStore {
	ps, _ := app.offchainStore.(*store.PostgresStore)
	return ps
}

// GetBadgerStore returns the badger store for REST handlers.
func (app *SageApp) GetBadgerStore() *store.BadgerStore {
	return app.badgerStore
}

// GetGovEngine returns the governance engine for REST handlers.
func (app *SageApp) GetGovEngine() *governance.Engine {
	app.runtimeViewMu.RLock()
	defer app.runtimeViewMu.RUnlock()

	return app.govEngine
}

// ---------------------------------------------------------------------------
// Governance transaction handlers
// ---------------------------------------------------------------------------

func isValidatorSetGovernanceOperation(op governance.ProposalOp) bool {
	switch op {
	case governance.OpAddValidator, governance.OpRemoveValidator, governance.OpUpdatePower:
		return true
	default:
		return false
	}
}

// validateAppV20ValidatorOperation binds the SAGE validator identity used by
// governance to the exact Ed25519 key CometBFT will update. Before app-v20 the
// two values were independently accepted, so a proposal could mutate validator
// A in the app while returning a ValidatorUpdate for key B. Keep this helper
// fork-scoped at every call site to preserve historical replay.
func (app *SageApp) validateAppV20ValidatorOperation(
	op governance.ProposalOp,
	targetID string,
	targetPubKey []byte,
	targetPower int64,
) error {
	if !isValidatorSetGovernanceOperation(op) {
		return fmt.Errorf("operation %d is not a validator-set operation", op)
	}

	idPubKey, err := auth.AgentIDToPublicKey(targetID)
	if err != nil {
		return fmt.Errorf("target validator ID must be a 32-byte lowercase-hex Ed25519 public key: %w", err)
	}
	canonicalID := auth.PublicKeyToAgentID(idPubKey)
	if targetID != canonicalID {
		return fmt.Errorf("target validator ID must use canonical lowercase hex")
	}

	if op == governance.OpAddValidator && len(targetPubKey) == 0 {
		return fmt.Errorf("add_validator requires target_pubkey")
	}
	if len(targetPubKey) != 0 {
		if len(targetPubKey) != ed25519.PublicKeySize {
			return fmt.Errorf("target_pubkey has length %d, want %d", len(targetPubKey), ed25519.PublicKeySize)
		}
		if !bytes.Equal(targetPubKey, idPubKey) {
			return fmt.Errorf("target_pubkey does not match target validator ID")
		}
	}
	if op != governance.OpAddValidator {
		if existing, exists := app.validators.GetValidator(targetID); exists && len(existing.PublicKey) != 0 {
			if len(existing.PublicKey) != ed25519.PublicKeySize || !bytes.Equal(existing.PublicKey, idPubKey) {
				return fmt.Errorf("existing validator public key does not match its canonical validator ID")
			}
		}
	}

	if err := app.govEngine.ValidateValidatorOperationV20(op, targetID, targetPower); err != nil {
		return err
	}
	if op == governance.OpAddValidator {
		if _, exists := app.validators.GetValidator(targetID); !exists && len(app.validators.GetAll()) >= maxAppV20Validators {
			return fmt.Errorf("validator set already has the app-v20 maximum of %d members", maxAppV20Validators)
		}
	}
	if op == governance.OpRemoveValidator {
		if err := app.requireScopeValidatorRemovalReady(targetID); err != nil {
			return fmt.Errorf("validator removal blocked: %w", err)
		}
	}
	return nil
}

// processGovPropose handles a TxTypeGovPropose transaction.
func (app *SageApp) processGovPropose(parsedTx *tx.ParsedTx, height int64, _ time.Time) *abcitypes.ExecTxResult {
	if parsedTx.GovPropose == nil {
		return &abcitypes.ExecTxResult{Code: 70, Log: "missing governance propose payload"}
	}

	proposerID := auth.PublicKeyToAgentID(parsedTx.PublicKey)
	gp := parsedTx.GovPropose
	op := governance.ProposalOp(gp.Operation)
	if isValidatorSetGovernanceOperation(op) && app.appV20PendingPlanFreezesValidatorReconfiguration() {
		return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: validator reconfiguration is frozen while the app-v20 activation plan is pending"}
	}

	// Historically the outer governance actor also had to be the registered
	// admin. App-v20 permits an exact action-bound operator/admin request signer
	// to authorize a distinct active validator key, while proposal identity,
	// voting power, cooldown, and deterministic ID remain attached to the outer
	// signer. Direct/no-proof proposals retain the historical outer-admin rule.
	delegated := app.postAppV20Fork(height) && isDelegatedGovernanceProof(parsedTx)
	var delegatedAuthorizerID string
	if delegated {
		outerValidator, active := app.validators.GetValidator(proposerID)
		if !active || outerValidator.Power <= 0 {
			return &abcitypes.ExecTxResult{Code: 72, Log: "delegated governance outer actor is not an active on-chain validator"}
		}
		authorizerID, proofErr := app.verifyCurrentAgentIdentity(parsedTx, height)
		if proofErr != nil {
			return &abcitypes.ExecTxResult{Code: 72, Log: "delegated governance authorizer is invalid: " + proofErr.Error()}
		}
		delegatedAuthorizerID = authorizerID
		if !app.isGlobalAdminAgent(authorizerID, height) {
			return &abcitypes.ExecTxResult{Code: 72, Log: "only admin agents can authorize governance proposals"}
		}
	} else {
		if !app.isGlobalAdminAgent(proposerID, height) {
			return &abcitypes.ExecTxResult{Code: 72, Log: "only admin agents can propose governance changes"}
		}
	}
	// Keep the two branches separate: an outer validator that also happens to be
	// admin must never bypass validation of its distinct embedded operator.

	// app-v24: op 9 is a Root-authorized, explicitly voted repair of the exact
	// app-v23 terminal-hash regression population. It is unknown before H+1,
	// requires key separation between the current Root credential and an active
	// validator outer signer, binds TargetID to the canonical payload, and checks
	// present eligibility now as well as immediately before quorum execution.
	if op == governance.OpMemoryHashReanchor {
		if !app.postAppV24Rules(height) {
			return &abcitypes.ExecTxResult{Code: 72, Log: fmt.Sprintf("governance propose: unknown operation %d", op)}
		}
		if !delegated {
			return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: OpMemoryHashReanchor requires the current Root credential delegated through an active validator"}
		}
		if authorizerErr := app.requireCurrentRootMemoryHashReanchorAuthorizer(
			delegatedAuthorizerID,
		); authorizerErr != nil {
			return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: " + authorizerErr.Error()}
		}
		if _, reanchorErr := app.validateAppV24MemoryHashReanchorFields(
			gp.TargetID,
			gp.TargetPubKey,
			gp.TargetPower,
			gp.Payload,
			height,
			true,
		); reanchorErr != nil {
			return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: invalid OpMemoryHashReanchor: " + reanchorErr.Error()}
		}
	}
	if op == governance.OpMemoryLegacyAdopt {
		if !app.postAppV25Rules(height) {
			return &abcitypes.ExecTxResult{Code: 72, Log: fmt.Sprintf("governance propose: unknown operation %d", op)}
		}
		if !delegated {
			return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: OpMemoryLegacyAdopt requires the current Root credential delegated through an active validator"}
		}
		if authorizerErr := app.requireCurrentRootMemoryLegacyAdoptionAuthorizer(
			delegatedAuthorizerID,
		); authorizerErr != nil {
			return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: " + authorizerErr.Error()}
		}
		if _, adoptionErr := app.validateAppV25MemoryLegacyAdoptionFields(
			gp.TargetID,
			gp.TargetPubKey,
			gp.TargetPower,
			gp.Payload,
			height,
			true,
		); adoptionErr != nil {
			return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: invalid OpMemoryLegacyAdopt: " + adoptionErr.Error()}
		}
	}
	if op == governance.OpDomainContinuityAdopt {
		if !app.postAppV25Rules(height) {
			return &abcitypes.ExecTxResult{Code: 72, Log: fmt.Sprintf("governance propose: unknown operation %d", op)}
		}
		if !delegated {
			return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: OpDomainContinuityAdopt requires the current Root credential delegated through an active validator"}
		}
		if authorizerErr := app.requireCurrentRootDomainContinuityAuthorizer(
			delegatedAuthorizerID,
		); authorizerErr != nil {
			return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: " + authorizerErr.Error()}
		}
		if _, continuityErr := app.validateAppV25DomainContinuityFields(
			gp.TargetID, gp.TargetPubKey, gp.TargetPower, gp.Payload, height,
		); continuityErr != nil {
			return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: invalid OpDomainContinuityAdopt: " + continuityErr.Error()}
		}
	}

	// app-v8: OpUpgrade proposals must NOT be creatable on the generic gov path —
	// they would bypass processUpgradePropose's canonical-name + regression +
	// at-most-one-pending guards (a non-canonical name bumps version.app yet
	// flips no fork gate: the v8.4.x halt class). Force them through
	// processUpgradePropose, which is the only sanctioned creation site. Gated
	// behind postAppV8Fork so pre-fork chains (where op==5 was an undefined no-op
	// that errored at apply) replay byte-identically.
	if app.postAppV8Rules(height) && op == governance.OpUpgrade {
		return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: OpUpgrade must be created via UpgradePropose, not GovPropose"}
	}

	// app-v16: OpMemoryDomainRepair proposals must carry a valid, non-empty backfill
	// payload — the {memory_id, domain} list is the whole point of the op. Reject a
	// malformed/empty one at propose time so a supermajority-passed proposal never
	// fails at apply. Fork-gated (postAppV16Rules) so pre-fork chains — where op==6
	// was an undefined no-op that created an inert proposal — replay byte-identically.
	if app.postAppV16Rules(height) && op == governance.OpMemoryDomainRepair {
		var entries []tx.MemoryDomainRepairEntry
		if uErr := json.Unmarshal(gp.Payload, &entries); uErr != nil || len(entries) == 0 {
			return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: OpMemoryDomainRepair requires a non-empty JSON [{memory_id,domain}] payload"}
		}
		for _, e := range entries {
			if e.MemoryID == "" || e.Domain == "" {
				return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: OpMemoryDomainRepair entries require non-empty memory_id and domain"}
			}
		}
	}

	// app-v20: a scope action is the governance decision itself. Its payload is
	// one canonical, versioned scope-record template; consensus supplies only
	// the execution heights after quorum. Keep this validation fork-aware so a
	// historical pre-v20 op==8 remains the same inert unknown operation that an
	// older binary would record and later fail to apply.
	if app.postAppV20Fork(height) && op == governance.OpScopeAction {
		if _, scopeErr := app.prepareScopeProposal(gp.TargetID, gp.TargetPubKey, gp.TargetPower, gp.Payload, proposerID, height, false); scopeErr != nil {
			return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: invalid OpScopeAction: " + scopeErr.Error()}
		}
	}
	if app.postAppV20Fork(height) && op == governance.OpMemoryTaint {
		if !app.postAppV30Fork(height) {
			return &abcitypes.ExecTxResult{Code: 72, Log: fmt.Sprintf("governance propose: unknown operation %d", op)}
		}
		if _, taintErr := app.validateAppV30TaintProposal(
			gp.TargetID,
			gp.TargetPubKey,
			gp.TargetPower,
			gp.Payload,
			height,
		); taintErr != nil {
			return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: invalid OpMemoryTaint: " + taintErr.Error()}
		}
	}
	if app.postAppV20Fork(height) {
		if isValidatorSetGovernanceOperation(op) {
			if validatorErr := app.validateAppV20ValidatorOperation(op, gp.TargetID, gp.TargetPubKey, gp.TargetPower); validatorErr != nil {
				return &abcitypes.ExecTxResult{Code: 72, Log: "governance propose: invalid validator operation: " + validatorErr.Error()}
			}
		} else {
			switch op {
			case governance.OpDomainReassign,
				governance.OpMemoryDomainRepair,
				governance.OpSyncGroupAction,
				governance.OpScopeAction,
				governance.OpMemoryHashReanchor,
				governance.OpMemoryLegacyAdopt,
				governance.OpDomainContinuityAdopt,
				governance.OpMemoryTaint:
				// Each known non-validator operation has its own validation and/or
				// intentionally inert attestation semantics.
			case governance.OpUpgrade:
				// Rejected by the dedicated post-app-v8 guard above.
			default:
				return &abcitypes.ExecTxResult{Code: 72, Log: fmt.Sprintf("governance propose: unknown operation %d", op)}
			}
		}
	}

	autoVote := op != governance.OpMemoryHashReanchor &&
		op != governance.OpMemoryLegacyAdopt &&
		op != governance.OpDomainContinuityAdopt &&
		(op != governance.OpMemoryTaint || !app.postAppV30Fork(height))
	var proposalID string
	var propErr error
	switch {
	case op == governance.OpMemoryLegacyAdopt:
		proposalID, propErr = app.govEngine.ProposeMemoryLegacyAdoption(
			proposerID, gp.TargetID, gp.TargetPubKey,
			gp.TargetPower, gp.ExpiryBlocks, gp.Reason, height,
			gp.Payload,
		)
	case op == governance.OpDomainContinuityAdopt:
		proposalID, propErr = app.govEngine.ProposeDomainContinuityAdoption(
			proposerID, gp.TargetID, gp.TargetPubKey,
			gp.TargetPower, gp.ExpiryBlocks, gp.Reason, height,
			gp.Payload,
		)
	case autoVote:
		proposalID, propErr = app.govEngine.Propose(
			proposerID, op, gp.TargetID, gp.TargetPubKey,
			gp.TargetPower, gp.ExpiryBlocks, gp.Reason, height,
			gp.Payload,
		)
	default:
		proposalID, propErr = app.govEngine.ProposeWithoutAutoVote(
			proposerID, op, gp.TargetID, gp.TargetPubKey,
			gp.TargetPower, gp.ExpiryBlocks, gp.Reason, height,
			gp.Payload,
		)
	}
	if propErr != nil {
		return &abcitypes.ExecTxResult{Code: 73, Log: "governance propose failed: " + propErr.Error()}
	}

	app.logger.Info().
		Str("proposal_id", proposalID).
		Str("proposer", proposerID).
		Uint8("operation", uint8(gp.Operation)).
		Str("target", gp.TargetID).
		Msg("governance proposal created")

	// Buffer offchain proposal write for Commit.
	expiryBlocks := gp.ExpiryBlocks
	if expiryBlocks <= 0 {
		expiryBlocks = governance.DefaultExpiryBlocks
	}
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "gov_proposal",
		data: govProposalData{
			ProposalID:    proposalID,
			Operation:     app.governanceOperationName(op, height),
			TargetID:      gp.TargetID,
			TargetPower:   gp.TargetPower,
			ProposerID:    proposerID,
			Status:        string(governance.StatusVoting),
			CreatedHeight: height,
			ExpiryHeight:  height + expiryBlocks,
			Reason:        gp.Reason,
		},
	})

	if autoVote {
		// Historical operations retain their proposal-time auto-vote and
		// matching off-chain projection. Repair/adoption operations deliberately
		// record neither until a validator submits an explicit GovVote.
		app.pendingWrites = append(app.pendingWrites, pendingWrite{
			writeType: "gov_vote",
			data: govVoteData{
				ProposalID:  proposalID,
				ValidatorID: proposerID,
				Decision:    "accept",
				Height:      height,
			},
		})
	}

	return &abcitypes.ExecTxResult{Code: 0, Log: "proposal created: " + proposalID}
}

// processGovVote handles a TxTypeGovVote transaction.
func (app *SageApp) processGovVote(parsedTx *tx.ParsedTx, height int64, _ time.Time) *abcitypes.ExecTxResult {
	if parsedTx.GovVote == nil {
		return &abcitypes.ExecTxResult{Code: 74, Log: "missing governance vote payload"}
	}

	voterID := auth.PublicKeyToAgentID(parsedTx.PublicKey)
	gv := parsedTx.GovVote
	if app.postAppV20Fork(height) {
		if err := app.authorizeDelegatedScopeMutation(parsedTx, gv.ProposalID); err != nil {
			return &abcitypes.ExecTxResult{Code: 76, Log: "governance vote authorization failed: " + err.Error()}
		}
	}

	decisionStr := voteDecisionToGovString(gv.Decision)
	if decisionStr == "" {
		return &abcitypes.ExecTxResult{Code: 75, Log: "invalid vote decision"}
	}

	if err := app.govEngine.Vote(gv.ProposalID, voterID, decisionStr, height); err != nil {
		return &abcitypes.ExecTxResult{Code: 76, Log: "governance vote failed: " + err.Error()}
	}

	app.logger.Info().
		Str("proposal_id", gv.ProposalID).
		Str("voter", voterID).
		Str("decision", decisionStr).
		Msg("governance vote recorded")

	// Buffer offchain vote write for Commit.
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "gov_vote",
		data: govVoteData{
			ProposalID:  gv.ProposalID,
			ValidatorID: voterID,
			Decision:    decisionStr,
			Height:      height,
		},
	})

	return &abcitypes.ExecTxResult{Code: 0, Log: "vote recorded"}
}

// processGovCancel handles a TxTypeGovCancel transaction.
func (app *SageApp) processGovCancel(parsedTx *tx.ParsedTx, height int64, _ time.Time) *abcitypes.ExecTxResult {
	if parsedTx.GovCancel == nil {
		return &abcitypes.ExecTxResult{Code: 77, Log: "missing governance cancel payload"}
	}

	cancellerID := auth.PublicKeyToAgentID(parsedTx.PublicKey)
	gc := parsedTx.GovCancel
	cancelsAppV20 := false
	cancelsMemoryLegacyAdoption := false
	auditComplete, auditErr := app.appV20LegacyResourceAuditComplete()
	if auditErr != nil {
		panic(fmt.Sprintf("sage: cannot inspect app-v20 audit marker before governance cancellation: %v", auditErr))
	}
	if auditComplete {
		proposal, proposalErr := app.govEngine.LoadProposal(gc.ProposalID)
		if proposalErr != nil {
			return &abcitypes.ExecTxResult{Code: 78, Log: "governance cancel failed: " + proposalErr.Error()}
		}
		cancelsAppV20 = isAppV20CeremonyProposal(proposal)
		cancelsMemoryLegacyAdoption =
			app.postAppV25Rules(height) &&
				proposal.Operation == governance.OpMemoryLegacyAdopt
	} else if app.postAppV25Rules(height) {
		proposal, proposalErr := app.govEngine.LoadProposal(gc.ProposalID)
		if proposalErr != nil {
			return &abcitypes.ExecTxResult{Code: 78, Log: "governance cancel failed: " + proposalErr.Error()}
		}
		cancelsMemoryLegacyAdoption =
			proposal.Operation == governance.OpMemoryLegacyAdopt
	}
	if app.postAppV20Fork(height) {
		if err := app.authorizeDelegatedScopeMutation(parsedTx, gc.ProposalID); err != nil {
			return &abcitypes.ExecTxResult{Code: 78, Log: "governance cancel authorization failed: " + err.Error()}
		}
	}

	var cancelErr error
	if cancelsMemoryLegacyAdoption {
		cancelErr = app.govEngine.CancelMemoryLegacyAdoption(
			gc.ProposalID, cancellerID, height,
		)
	} else {
		cancelErr = app.govEngine.Cancel(gc.ProposalID, cancellerID, height)
	}
	if cancelErr != nil {
		return &abcitypes.ExecTxResult{Code: 78, Log: "governance cancel failed: " + cancelErr.Error()}
	}
	if cancelsAppV20 {
		if err := app.badgerStore.DeleteState(appV20LegacyResourceAuditStateKey); err != nil {
			panic(fmt.Sprintf("sage: failed to clear app-v20 audit marker with cancelled proposal %s: %v", gc.ProposalID, err))
		}
	}

	app.logger.Info().
		Str("proposal_id", gc.ProposalID).
		Str("canceller", cancellerID).
		Msg("governance proposal cancelled")

	// Buffer offchain status update for Commit.
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "gov_status_update",
		data: govStatusUpdateData{
			ProposalID: gc.ProposalID,
			Status:     string(governance.StatusCancelled),
		},
	})

	return &abcitypes.ExecTxResult{Code: 0, Log: "proposal cancelled"}
}

// ---------------------------------------------------------------------------
// v7.5 auto-upgrade machinery — STUB HANDLERS
//
// These three handlers (UpgradePropose / UpgradeCancel / UpgradeRevert)
// are intentionally stubs for v7.5 task #0. They prove that the codec and
// the ABCI dispatch switch can round-trip the new tx types end-to-end:
//   - identity verification runs
//   - payload validation runs
//   - the action is logged
//   - the tx is accepted with code 0
//
// They DO NOT mutate ABCI state (no BadgerDB writes, no pendingWrites,
// no governance.Engine calls, no consensus param updates). State wiring
// — UpgradePlan persistence, the upgrade-watchdog goroutine, the
// FinalizeBlock activation check, the rollback snapshot — lands in a
// later commit alongside the watchdog. See:
//   - docs/ROADMAP.md (v7.5/v8 section)
//   - /tmp/sage-roadmap/upgrade-machinery.md (full design)
//
// Error code allocation: codes 47, 48, 49 (each handler reuses its single
// code for both missing-payload and identity-verification failures, in
// line with the processOrgRegister / processOrgAddMember pattern).

// defaultUpgradeDelayBlocks is the chain-side floor on how far in the
// future an UpgradePlan's ActivationHeight is computed from the
// proposal-execution block. Used when the proposal payload's
// UpgradeDelayBlocks is zero or below the floor. ~10 min at 3s blocks.
const defaultUpgradeDelayBlocks = int64(200)

// UpgradeProposalPayload is the JSON body carried in a governance OpUpgrade
// proposal's Payload (app-v8). It fully determines the UpgradePlanRecord that
// gets persisted once the proposal reaches 2/3 quorum, so the supermajority is
// approving an exact, immutable plan — there is nothing for an executor to
// substitute (unlike OpDomainReassign, which needs a follow-up body-match tx).
type UpgradeProposalPayload struct {
	Name               string `json:"name"`
	TargetAppVersion   uint64 `json:"target_app_version"`
	BinarySHA256       string `json:"binary_sha256,omitempty"`
	UpgradeDelayBlocks int64  `json:"upgrade_delay_blocks,omitempty"`
	GovernanceDomain   string `json:"governance_domain,omitempty"`
	LineageRepair      string `json:"lineage_repair,omitempty"`
}

// applyUpgradeProposal persists the pending UpgradePlanRecord for an executed
// (2/3-accepted) app-v8 OpUpgrade proposal. Runs in FinalizeBlock's governance
// post-processing (before the activation block), so the plan's ActivationHeight
// (= height + delay, delay >= 200) is always in the future and never activates
// in the same block. Deterministic on every replica: it reads only consensus
// state (the proposal payload, currentAppVersion, the pending-plan slot).
func (app *SageApp) applyUpgradeProposal(proposal *governance.ProposalState, height int64) error {
	if proposal == nil {
		return errors.New("apply upgrade proposal: nil proposal")
	}
	markerTagsCeremony := false
	if proposal.TargetID == appV20UpgradeName {
		auditComplete, err := app.appV20LegacyResourceAuditComplete()
		if err != nil {
			return fmt.Errorf("read app-v20 ceremony audit marker: %w", err)
		}
		markerTagsCeremony = auditComplete
	}
	var p UpgradeProposalPayload
	if err := json.Unmarshal(proposal.Payload, &p); err != nil {
		// Should never happen — we marshalled this payload ourselves at propose
		// time. Legacy proposals retain their deterministic skip; an app-v20
		// ceremony fails closed so the outer consensus transaction can discard the
		// proposal status change together with every other block mutation.
		app.logger.Error().Err(err).Str("proposal_id", proposal.ProposalID).Msg("app-v8: cannot decode upgrade proposal payload; skipping activation")
		if markerTagsCeremony {
			return fmt.Errorf("decode app-v20 upgrade proposal payload: %w", err)
		}
		return nil
	}
	appV20Ceremony := proposal.TargetID == appV20UpgradeName &&
		isAppV20CeremonyUpgrade(p.Name, p.TargetAppVersion, p.GovernanceDomain)
	if markerTagsCeremony && !appV20Ceremony {
		return fmt.Errorf("app-v20 ceremony audit marker does not match the exact proposal triple")
	}

	// Canonical-name re-guard at EXECUTE time (defense in depth). The sanctioned
	// creation path (processUpgradePropose) already enforces this, but a proposal
	// that predates the app-v8 gate could in principle have been created via the
	// generic gov path with a non-canonical name; persisting it would bump
	// version.app while flipping no fork gate (the v8.4.x halt class). Skip it.
	if want := tx.CanonicalUpgradeName(p.TargetAppVersion); p.Name != want {
		app.logger.Warn().
			Str("name", p.Name).
			Uint64("target_app_version", p.TargetAppVersion).
			Str("want", want).
			Msg("app-v8: approved upgrade has a non-canonical name; skipping plan persist")
		if appV20Ceremony {
			return fmt.Errorf("app-v20 upgrade has non-canonical name %q (want %q)", p.Name, want)
		}
		return nil
	}
	if appV20Ceremony {
		if p.TargetAppVersion != 20 || p.Name != appV20UpgradeName {
			return fmt.Errorf("app-v20 ceremony has name %q and target version %d", p.Name, p.TargetAppVersion)
		}
		if current := app.currentAppVersion(); current != 19 {
			app.logger.Warn().
				Uint64("current_app_version", current).
				Msg("app-v20 upgrade does not immediately follow app-v19; skipping plan persist")
			return fmt.Errorf("app-v20 upgrade requires current app version 19, got %d", current)
		}
		if !isCanonicalAppV20CeremonyDomain(p.GovernanceDomain) {
			app.logger.Warn().Str("name", p.Name).Msg("app-v20 upgrade has no canonical governance delegation domain; skipping plan persist")
			return fmt.Errorf("app-v20 upgrade has no canonical governance delegation domain")
		}
		if readinessErr := app.appV20ConsensusReadiness(); readinessErr != nil {
			app.logger.Warn().Err(readinessErr).Str("name", p.Name).Msg("app-v20 upgrade readiness failed; skipping plan persist")
			return fmt.Errorf("app-v20 upgrade readiness failed: %w", readinessErr)
		}
	}
	if p.Name == appV21UpgradeName {
		if p.TargetAppVersion != 21 {
			return fmt.Errorf("app-v21 upgrade has target version %d, want 21", p.TargetAppVersion)
		}
		if current := app.currentAppVersion(); current != 20 {
			return fmt.Errorf("app-v21 upgrade requires current app version 20, got %d", current)
		}
	}
	if p.Name == appV22UpgradeName {
		if p.TargetAppVersion != 22 {
			return fmt.Errorf("app-v22 upgrade has target version %d, want 22", p.TargetAppVersion)
		}
		if current := app.currentAppVersion(); current != 21 {
			return fmt.Errorf("app-v22 upgrade requires current app version 21, got %d", current)
		}
		if p.LineageRepair != "" {
			if _, _, repairErr := app.validateLegacyLineageRepair(p.LineageRepair); repairErr != nil {
				return fmt.Errorf("app-v22 lineage repair is invalid: %w", repairErr)
			}
		} else if _, ladderErr := app.validatePersistedAppV22PredecessorLadder(); ladderErr != nil {
			return fmt.Errorf("app-v22 upgrade has invalid predecessor ladder: %w", ladderErr)
		}
	}
	if p.Name == appV23UpgradeName {
		if p.TargetAppVersion != 23 {
			return fmt.Errorf("app-v23 upgrade has target version %d, want 23", p.TargetAppVersion)
		}
		if current := app.currentAppVersion(); current != 22 {
			return fmt.Errorf("app-v23 upgrade requires current app version 22, got %d", current)
		}
		if _, ladderErr := app.validatePersistedAppV23PredecessorLadder(); ladderErr != nil {
			return fmt.Errorf("app-v23 upgrade has invalid predecessor ladder: %w", ladderErr)
		}
	}
	if p.Name == appV24UpgradeName {
		if p.TargetAppVersion != 24 {
			return fmt.Errorf("app-v24 upgrade has target version %d, want 24", p.TargetAppVersion)
		}
		if current := app.currentAppVersion(); current != 23 {
			return fmt.Errorf("app-v24 upgrade requires current app version 23, got %d", current)
		}
		if _, predecessorErr := app.validateAppV24Predecessor(); predecessorErr != nil {
			return fmt.Errorf("app-v24 upgrade has invalid predecessor: %w", predecessorErr)
		}
	}
	if p.Name == appV25UpgradeName {
		if p.TargetAppVersion != 25 {
			return fmt.Errorf("app-v25 upgrade has target version %d, want 25", p.TargetAppVersion)
		}
		if current := app.currentAppVersion(); current != 24 {
			return fmt.Errorf("app-v25 upgrade requires current app version 24, got %d", current)
		}
		if _, predecessorErr := app.validateAppV25Predecessor(); predecessorErr != nil {
			return fmt.Errorf("app-v25 upgrade has invalid predecessor: %w", predecessorErr)
		}
	}
	if p.Name == appV26UpgradeName {
		if p.TargetAppVersion != 26 {
			return fmt.Errorf("app-v26 upgrade has target version %d, want 26", p.TargetAppVersion)
		}
		if current := app.currentAppVersion(); current != 25 {
			return fmt.Errorf("app-v26 upgrade requires current app version 25, got %d", current)
		}
		if _, predecessorErr := app.validateAppV26Predecessor(); predecessorErr != nil {
			return fmt.Errorf("app-v26 upgrade has invalid predecessor: %w", predecessorErr)
		}
	}
	if p.Name == appV27UpgradeName {
		if p.TargetAppVersion != 27 {
			return fmt.Errorf("app-v27 upgrade has target version %d, want 27", p.TargetAppVersion)
		}
		if current := app.currentAppVersion(); current != 26 {
			return fmt.Errorf("app-v27 upgrade requires current app version 26, got %d", current)
		}
		if _, predecessorErr := app.validateAppV27Predecessor(); predecessorErr != nil {
			return fmt.Errorf("app-v27 upgrade has invalid predecessor: %w", predecessorErr)
		}
	}
	if p.Name == appV28UpgradeName {
		if p.TargetAppVersion != 28 {
			return fmt.Errorf("app-v28 upgrade has target version %d, want 28", p.TargetAppVersion)
		}
		if current := app.currentAppVersion(); current != 27 {
			return fmt.Errorf("app-v28 upgrade requires current app version 27, got %d", current)
		}
		if _, predecessorErr := app.validateAppV28Predecessor(); predecessorErr != nil {
			return fmt.Errorf("app-v28 upgrade has invalid predecessor: %w", predecessorErr)
		}
	}
	if p.Name == appV29UpgradeName {
		if p.TargetAppVersion != 29 {
			return fmt.Errorf("app-v29 upgrade has target version %d, want 29", p.TargetAppVersion)
		}
		if current := app.currentAppVersion(); current != 28 {
			return fmt.Errorf("app-v29 upgrade requires current app version 28, got %d", current)
		}
		if _, predecessorErr := app.validateAppV29Predecessor(); predecessorErr != nil {
			return fmt.Errorf("app-v29 upgrade has invalid predecessor: %w", predecessorErr)
		}
	}
	if p.Name == appV30UpgradeName {
		if p.TargetAppVersion != 30 {
			return fmt.Errorf("app-v30 upgrade has target version %d, want 30", p.TargetAppVersion)
		}
		if current := app.currentAppVersion(); current != 29 {
			return fmt.Errorf("app-v30 upgrade requires current app version 29, got %d", current)
		}
		if _, predecessorErr := app.validateAppV30Predecessor(); predecessorErr != nil {
			return fmt.Errorf("app-v30 upgrade has invalid predecessor: %w", predecessorErr)
		}
	}
	if p.Name == appV31UpgradeName {
		if p.TargetAppVersion != 31 {
			return fmt.Errorf("app-v31 upgrade has target version %d, want 31", p.TargetAppVersion)
		}
		if current := app.currentAppVersion(); current != 30 {
			return fmt.Errorf("app-v31 upgrade requires current app version 30, got %d", current)
		}
		if _, predecessorErr := app.validateAppV31Predecessor(); predecessorErr != nil {
			return fmt.Errorf("app-v31 upgrade has invalid predecessor: %w", predecessorErr)
		}
	}

	// Execution-height regression re-guard: the chain's committed app version
	// may have advanced (another upgrade activated) between propose and quorum.
	// currentAppVersion() reads in-memory fork heights set identically on every
	// replica at this point, so this branch is replica-deterministic.
	if p.TargetAppVersion <= app.currentAppVersion() {
		app.logger.Warn().
			Str("name", p.Name).
			Uint64("target_app_version", p.TargetAppVersion).
			Uint64("current_app_version", app.currentAppVersion()).
			Msg("app-v8: approved upgrade no longer advances the app version (regression/no-op); skipping plan persist")
		if appV20Ceremony {
			return fmt.Errorf("app-v20 upgrade target version %d does not advance current version %d", p.TargetAppVersion, app.currentAppVersion())
		}
		return nil
	}

	// At-most-one-pending-plan re-guard at EXECUTE time. The propose-time check
	// ran when no plan was pending, but the gov:active singleton only serialises
	// PROPOSALS — a plan persisted by a prior approved upgrade (awaiting its
	// ActivationHeight) is a separate slot. Never overwrite it; SetUpgradePlan
	// would clobber the single 'upgrade:plan' key silently.
	existing, getErr := app.badgerStore.GetUpgradePlan()
	if getErr != nil && !errors.Is(getErr, store.ErrNoUpgradePlan) {
		app.logger.Error().Err(getErr).Str("name", p.Name).Msg("app-v8: read pending upgrade plan failed")
		if appV20Ceremony {
			return fmt.Errorf("read pending plan before app-v20 upgrade execution: %w", getErr)
		}
	}
	if existing != nil {
		app.logger.Warn().
			Str("name", p.Name).
			Str("pending_plan", existing.Name).
			Int64("pending_activation_height", existing.ActivationHeight).
			Msg("app-v8: a plan is already pending; skipping persist of the newly-approved upgrade")
		if appV20Ceremony {
			return fmt.Errorf("cannot persist app-v20 upgrade plan while plan %q is pending", existing.Name)
		}
		return nil
	}
	delay := p.UpgradeDelayBlocks
	if floor := effectiveUpgradeDelayFloorBlocks(); delay < floor {
		delay = floor
	}
	rec := &store.UpgradePlanRecord{
		Name:             p.Name,
		TargetAppVersion: p.TargetAppVersion,
		ActivationHeight: height + delay,
		BinarySHA256:     p.BinarySHA256,
		GovernanceDomain: p.GovernanceDomain,
		LineageRepair:    p.LineageRepair,
		ProposedAt:       height,
		ProposerID:       proposal.ProposerID,
	}
	if p.LineageRepair != "" {
		rec.LineageProposalID = proposal.ProposalID
		rec.LineageApprovedHeight = height
	}
	if setErr := app.badgerStore.SetUpgradePlan(rec); setErr != nil {
		app.logger.Error().Err(setErr).Str("name", p.Name).Msg("app-v8: persist approved upgrade plan failed")
		return setErr
	}
	app.logger.Info().
		Str("name", p.Name).
		Uint64("target_app_version", p.TargetAppVersion).
		Int64("activation_height", rec.ActivationHeight).
		Str("proposal_id", proposal.ProposalID).
		Int64("height", height).
		Msg("app-v8: upgrade plan persisted after 2/3 governance quorum")
	return nil
}

// processUpgradePropose handles a TxTypeUpgradePropose transaction.
// On success, persists an UpgradePlanRecord in BadgerDB with
// ActivationHeight = height + max(payload.UpgradeDelayBlocks, defaultUpgradeDelayBlocks).
// At most one pending plan at a time — a proposal arriving while
// another is pending is rejected (code 47).
func (app *SageApp) processUpgradePropose(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	prop := parsedTx.UpgradePropose
	if prop == nil {
		return &abcitypes.ExecTxResult{Code: 47, Log: "missing upgrade propose payload"}
	}

	// Verify agent identity on-chain via embedded Ed25519 proof.
	proposerID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}

	// Validate required fields.
	if prop.Name == "" {
		return &abcitypes.ExecTxResult{Code: 47, Log: "upgrade propose: name is required"}
	}
	if prop.TargetAppVersion == 0 {
		return &abcitypes.ExecTxResult{Code: 47, Log: "upgrade propose: target_app_version must be > 0"}
	}
	appV20Ceremony := isAppV20CeremonyUpgrade(prop.Name, prop.TargetAppVersion, prop.GovernanceDomain)
	if appV20Ceremony {
		// app-v20 changes the consensus persistence boundary and is deliberately
		// not a skip-ahead upgrade. Requiring the immediately preceding app version
		// prevents an old chain from reaching the Internet-federation rules without
		// every intervening consensus invariant being active.
		if current := app.currentAppVersion(); current != 19 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v20 requires current committed app version 19 (got %d)", current)}
		}
		if !isCanonicalAppV20CeremonyDomain(prop.GovernanceDomain) {
			return &abcitypes.ExecTxResult{Code: 47, Log: "upgrade propose: app-v20 requires a canonical 32-byte lowercase governance_domain"}
		}
	}
	if prop.Name == appV21UpgradeName {
		if prop.TargetAppVersion != 21 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v21 requires target_app_version 21 (got %d)", prop.TargetAppVersion)}
		}
		if current := app.currentAppVersion(); current != 20 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v21 requires current committed app version 20 (got %d)", current)}
		}
	}
	if prop.Name == appV22UpgradeName {
		if prop.TargetAppVersion != 22 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v22 requires target_app_version 22 (got %d)", prop.TargetAppVersion)}
		}
		if current := app.currentAppVersion(); current != 21 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v22 requires current committed app version 21 (got %d)", current)}
		}
		if prop.GovernanceDomain != "" {
			return &abcitypes.ExecTxResult{Code: 47, Log: "upgrade propose: app-v22 must not carry an app-v20 governance_domain tail"}
		}
		if prop.LineageRepair != "" {
			if _, _, repairErr := app.validateLegacyLineageRepair(prop.LineageRepair); repairErr != nil {
				return &abcitypes.ExecTxResult{Code: 47, Log: "upgrade propose: app-v22 lineage repair is invalid: " + repairErr.Error()}
			}
		} else if _, ladderErr := app.validatePersistedAppV22PredecessorLadder(); ladderErr != nil {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v22 predecessor ladder is invalid: %v", ladderErr)}
		}
	} else if prop.LineageRepair != "" {
		return &abcitypes.ExecTxResult{Code: 47, Log: "upgrade propose: lineage repair is admitted only for app-v22"}
	}
	if prop.Name == appV23UpgradeName {
		if prop.TargetAppVersion != 23 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v23 requires target_app_version 23 (got %d)", prop.TargetAppVersion)}
		}
		if current := app.currentAppVersion(); current != 22 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v23 requires current committed app version 22 (got %d)", current)}
		}
		if _, ladderErr := app.validatePersistedAppV23PredecessorLadder(); ladderErr != nil {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v23 predecessor ladder is invalid: %v", ladderErr)}
		}
	}
	if prop.Name == appV24UpgradeName {
		if prop.TargetAppVersion != 24 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v24 requires target_app_version 24 (got %d)", prop.TargetAppVersion)}
		}
		if current := app.currentAppVersion(); current != 23 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v24 requires current committed app version 23 (got %d)", current)}
		}
		if _, predecessorErr := app.validateAppV24Predecessor(); predecessorErr != nil {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v24 predecessor is invalid: %v", predecessorErr)}
		}
	}
	if prop.Name == appV25UpgradeName {
		if prop.TargetAppVersion != 25 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v25 requires target_app_version 25 (got %d)", prop.TargetAppVersion)}
		}
		if current := app.currentAppVersion(); current != 24 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v25 requires current committed app version 24 (got %d)", current)}
		}
		if _, predecessorErr := app.validateAppV25Predecessor(); predecessorErr != nil {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v25 predecessor is invalid: %v", predecessorErr)}
		}
	}
	if prop.Name == appV26UpgradeName {
		if prop.TargetAppVersion != 26 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v26 requires target_app_version 26 (got %d)", prop.TargetAppVersion)}
		}
		if current := app.currentAppVersion(); current != 25 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v26 requires current committed app version 25 (got %d)", current)}
		}
		if _, predecessorErr := app.validateAppV26Predecessor(); predecessorErr != nil {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v26 predecessor is invalid: %v", predecessorErr)}
		}
	}
	if prop.Name == appV27UpgradeName {
		if prop.TargetAppVersion != 27 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v27 requires target_app_version 27 (got %d)", prop.TargetAppVersion)}
		}
		if current := app.currentAppVersion(); current != 26 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v27 requires current committed app version 26 (got %d)", current)}
		}
		if _, predecessorErr := app.validateAppV27Predecessor(); predecessorErr != nil {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v27 predecessor is invalid: %v", predecessorErr)}
		}
	}
	if prop.Name == appV28UpgradeName {
		if prop.TargetAppVersion != 28 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v28 requires target_app_version 28 (got %d)", prop.TargetAppVersion)}
		}
		if current := app.currentAppVersion(); current != 27 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v28 requires current committed app version 27 (got %d)", current)}
		}
		if _, predecessorErr := app.validateAppV28Predecessor(); predecessorErr != nil {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v28 predecessor is invalid: %v", predecessorErr)}
		}
	}
	if prop.Name == appV29UpgradeName {
		if prop.TargetAppVersion != 29 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v29 requires target_app_version 29 (got %d)", prop.TargetAppVersion)}
		}
		if current := app.currentAppVersion(); current != 28 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v29 requires current committed app version 28 (got %d)", current)}
		}
		if _, predecessorErr := app.validateAppV29Predecessor(); predecessorErr != nil {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v29 predecessor is invalid: %v", predecessorErr)}
		}
	}
	if prop.Name == appV30UpgradeName {
		if prop.TargetAppVersion != 30 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v30 requires target_app_version 30 (got %d)", prop.TargetAppVersion)}
		}
		if current := app.currentAppVersion(); current != 29 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v30 requires current committed app version 29 (got %d)", current)}
		}
		if _, predecessorErr := app.validateAppV30Predecessor(); predecessorErr != nil {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v30 predecessor is invalid: %v", predecessorErr)}
		}
	}
	if prop.Name == appV31UpgradeName {
		if prop.TargetAppVersion != 31 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v31 requires target_app_version 31 (got %d)", prop.TargetAppVersion)}
		}
		if current := app.currentAppVersion(); current != 30 {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v31 requires current committed app version 30 (got %d)", current)}
		}
		if _, predecessorErr := app.validateAppV31Predecessor(); predecessorErr != nil {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: app-v31 predecessor is invalid: %v", predecessorErr)}
		}
	}

	// app-v6 (postV8_5Fork): self-defending consensus guards on the proposal.
	// Pre-fork this entire block is skipped, so historical blocks — which
	// accepted non-canonical names / regressions with Code 0 — replay
	// byte-identically. At this point Name != "" (rejected above) and
	// TargetAppVersion != 0 are already guaranteed, so CanonicalUpgradeName(0)
	// is never compared. recordV8_5Branch fires once here for the whole
	// handler, mirroring processDomainReassign's single recordV8Branch call.
	postV85 := app.postV8_5Fork(height)
	recordV8_5Branch(postV85)
	if postV85 {
		// Change 1: the plan Name MUST be the canonical fork-gate activation
		// key for its TargetAppVersion. A mismatch (e.g. a human binary label
		// "v8.5.0" instead of "app-v6") bumps the CometBFT app version at
		// activation but leaves every postV8_*Fork gate false forever,
		// silently disabling the consensus rules the upgrade was meant to
		// enable. The watchdog already derives Name from CanonicalUpgradeName;
		// this defends the chain against any other proposer that does not.
		if want := tx.CanonicalUpgradeName(prop.TargetAppVersion); prop.Name != want {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: non-canonical name %q for target_app_version=%d (want %q)",
				prop.Name, prop.TargetAppVersion, want)}
		}

		// Change 2: regression / no-op guard. CometBFT offers no protection
		// against a plan that bumps consensus_params.version.app DOWNWARD
		// (a fatal app-version regression at the handshake) or re-proposes the
		// current version (a no-op that burns the single pending-plan slot).
		// currentAppVersion() is the chain's committed version — the same value
		// Info() announces and FinalizeBlock bumps version.app to — derived
		// deterministically from the activated fork gates, so every replica
		// evaluates this identically at this height. <= rejects equality too
		// (the no-op case); skip-ahead stays legal (reconcile backfills gates).
		cur := app.currentAppVersion()
		if prop.TargetAppVersion <= cur {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: target_app_version %d must exceed current committed app version %d (regression/no-op rejected)",
				prop.TargetAppVersion, cur)}
		}
	}

	// app-v8: once active, an UpgradePropose no longer self-activates. It is
	// routed through the existing 2/3 governance quorum (governance.OpUpgrade) —
	// the UpgradePlanRecord is persisted only after a validator supermajority
	// accepts (applyUpgradeProposal). Gated by postAppV8Fork's strict
	// greater-than, so pre-fork chains (every chain that exists today) replay the
	// self-activating path below BYTE-IDENTICALLY, and app-v8's OWN activating
	// propose — which runs while appV8AppliedHeight is still 0 — takes that same
	// old path (no chicken-and-egg). recordAppV8Branch fires once for the handler.
	// Uses postAppV8Rules (app-v8 OR app-v9), so a chain that skip-activated app-v9
	// without app-v8 still routes upgrades through the 2/3 quorum instead of
	// falling back to the legacy single-signer self-activating path below.
	postV8 := app.postAppV8Rules(height)
	recordAppV8Branch(postV8)
	// The exactly tagged app-v20 ceremony is never allowed to enter the legacy
	// single-signer path, even if a malformed chain is missing the app-v8 gate.
	// The exact-v19 prerequisite above plus this forced routing makes its
	// GovernanceDomain effective only after validator-supermajority approval.
	if postV8 || appV20Ceremony {
		// Canonical-name + regression guards run UNCONDITIONALLY on the app-v8
		// path: app-v8 is an INDEPENDENT gate, so it can be active on a chain
		// where postV8_5Fork is false and the guards above were skipped. Keeping
		// a non-canonical name (which would bump version.app yet flip no fork
		// gate — the v8.4.x halt class) or a version regression off the governance
		// ballot in the first place. Idempotent when both forks are active.
		if want := tx.CanonicalUpgradeName(prop.TargetAppVersion); prop.Name != want {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: non-canonical name %q for target_app_version=%d (want %q)",
				prop.Name, prop.TargetAppVersion, want)}
		}
		if prop.TargetAppVersion <= app.currentAppVersion() {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: target_app_version %d must exceed current committed app version %d (regression/no-op rejected)",
				prop.TargetAppVersion, app.currentAppVersion())}
		}

		// The governance proposer is the TX-SIGNING identity — the same
		// validator-power identity every other gov handler (processGovPropose,
		// processGovVote) and the validator set use. Keying the auto-accept vote
		// by the signing key is what lets a validator-proposer's own vote count
		// toward the 2/3 quorum (the agent-proof key may differ and would not).
		govProposerID := auth.PublicKeyToAgentID(parsedTx.PublicKey)

		// Admin-gated: seeding a chain-wide upgrade proposal occupies the single
		// governance slot, so restrict it to admin agents (mirrors
		// processGovPropose). This also closes a griefing vector — otherwise any
		// Ed25519 key could squat gov:active and stall validator-set governance,
		// and the per-proposer cooldown is defeated by key rotation. The
		// auto-upgrade watchdog targets a pre-app-v8 version, so it never reaches
		// this branch; app-v8+ upgrades are operator-driven.
		if app.postAppV23Rules(height) {
			if !app.isGlobalAdminAgent(proposerID, height) {
				return &abcitypes.ExecTxResult{Code: 47, Log: "upgrade propose: under app-v8 only admin agents may propose upgrades (2/3 governance quorum required)"}
			}
		} else {
			// Historical app-v8 governance keys both the proposal and its Admin
			// gate to the outer transaction signer. Preserve that identity
			// choice exactly until app-v23's credential-aware boundary applies.
			proposer, getErr := app.badgerStore.GetRegisteredAgent(govProposerID)
			if getErr != nil {
				return &abcitypes.ExecTxResult{Code: 47, Log: "upgrade propose: proposer not registered: " + getErr.Error()}
			}
			if proposer.Role != "admin" {
				return &abcitypes.ExecTxResult{Code: 47, Log: "upgrade propose: under app-v8 only admin agents may propose upgrades (2/3 governance quorum required)"}
			}
		}

		// Don't open a new upgrade vote while a previously-approved plan is still
		// pending activation: the gov:active singleton only serialises PROPOSALS,
		// not the separate pending-plan slot (see applyUpgradeProposal's re-guard).
		if existing, planErr := app.badgerStore.GetUpgradePlan(); planErr == nil && existing != nil {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
				"upgrade propose: plan %q is already pending (activation_height=%d)",
				existing.Name, existing.ActivationHeight)}
		}
		if appV20Ceremony {
			// Bootstrap is deliberately a dedicated block. Before this proposal
			// and its audit marker commit, a raw/forged target-20 transaction may
			// select only the crash-atomic storage boundary; it must not impose
			// v20 admission rules on unrelated legacy transactions in the block.
			if app.badgerStore.InConsensusTransaction() && !app.appV20StrictFinalize {
				if app.appV20FinalizeTxCount != 1 {
					return &abcitypes.ExecTxResult{Code: 47, Log: "upgrade propose: app-v20 bootstrap must be the only transaction in its block"}
				}
				if !app.appV20FinalizeBudgetOK {
					return &abcitypes.ExecTxResult{Code: appV20AtomicFinalizeBudgetCode, Log: appV20AtomicFinalizeBudgetLog}
				}
			}
			if resourceErr := validateAppV20TxResources(parsedTx); resourceErr != nil {
				return &abcitypes.ExecTxResult{Code: appV20ResourceLimitCode, Log: "app-v20 resource limit: " + resourceErr.Error()}
			}
			if readinessErr := app.appV20AuthenticatedProposalReadiness(); readinessErr != nil {
				return &abcitypes.ExecTxResult{Code: 47, Log: "upgrade propose: app-v20 readiness failed: " + readinessErr.Error()}
			}
		}

		payload, mErr := json.Marshal(UpgradeProposalPayload{
			Name:               prop.Name,
			TargetAppVersion:   prop.TargetAppVersion,
			BinarySHA256:       prop.BinarySHA256,
			UpgradeDelayBlocks: prop.UpgradeDelayBlocks,
			GovernanceDomain:   prop.GovernanceDomain,
			LineageRepair:      prop.LineageRepair,
		})
		if mErr != nil {
			return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf("upgrade propose: encode payload: %v", mErr)}
		}

		reason := "app-version upgrade to " + prop.Name
		var proposalID string
		var propErr error
		if prop.LineageRepair != "" {
			// Historical upgrade proposals mirror the proposer's ACCEPT vote.
			// A lineage repair is intentionally different: its historical
			// evidence requires an explicit, independent operator decision from
			// every validator, including the proposer on a single-node chain.
			proposalID, propErr = app.govEngine.ProposeWithoutAutoVote(
				govProposerID, governance.OpUpgrade, prop.Name, nil, 0,
				0 /* default expiry */, reason, height, payload,
			)
		} else {
			proposalID, propErr = app.govEngine.Propose(
				govProposerID, governance.OpUpgrade, prop.Name, nil, 0,
				0 /* default expiry */, reason, height, payload,
			)
		}
		if propErr != nil {
			return &abcitypes.ExecTxResult{Code: 47, Log: "upgrade propose: governance propose failed: " + propErr.Error()}
		}
		if appV20Ceremony {
			if markerErr := app.badgerStore.SetState(appV20LegacyResourceAuditStateKey, appV20LegacyResourceAuditValue); markerErr != nil {
				panic(fmt.Sprintf("sage: failed to persist app-v20 legacy resource audit marker after proposal %s: %v", proposalID, markerErr))
			}
			if app.badgerStore.InConsensusTransaction() {
				app.appV20ProposalBootstrapped = true
			}
		}

		// Mirror processGovPropose's offchain buffering. Ordinary historical
		// proposals include the proposer's auto-accept vote; repair proposals do
		// not, so the dashboard must not invent a vote absent from consensus.
		app.pendingWrites = append(app.pendingWrites, pendingWrite{
			writeType: "gov_proposal",
			data: govProposalData{
				ProposalID:    proposalID,
				Operation:     opToString(governance.OpUpgrade),
				TargetID:      prop.Name,
				ProposerID:    govProposerID,
				Status:        string(governance.StatusVoting),
				CreatedHeight: height,
				ExpiryHeight:  height + governance.DefaultExpiryBlocks,
				Reason:        reason,
			},
		})
		if prop.LineageRepair == "" {
			app.pendingWrites = append(app.pendingWrites, pendingWrite{
				writeType: "gov_vote",
				data: govVoteData{
					ProposalID:  proposalID,
					ValidatorID: govProposerID,
					Decision:    "accept",
					Height:      height,
				},
			})
		}

		app.logger.Info().
			Str("name", prop.Name).
			Uint64("target_app_version", prop.TargetAppVersion).
			Str("proposal_id", proposalID).
			Str("proposer_id", govProposerID).
			Int64("height", height).
			Msg("app-v8: upgrade routed through 2/3 governance quorum (awaiting validator votes)")

		return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf(
			"upgrade proposal created (awaiting 2/3 quorum): proposal_id=%s name=%s target_app_version=%d",
			proposalID, prop.Name, prop.TargetAppVersion)}
	}

	// Refuse if another plan is already pending. At-most-one semantics
	// keep the FinalizeBlock activation check deterministic and avoid
	// the question of "which plan wins" when two arrive in the same block.
	if existing, getErr := app.badgerStore.GetUpgradePlan(); getErr == nil && existing != nil {
		return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf(
			"upgrade propose: plan %q is already pending (activation_height=%d)",
			existing.Name, existing.ActivationHeight)}
	}

	// Activation height is chain-computed, not validator-chosen. Each
	// node sees the same height + delay, so every replica resolves the
	// same number deterministically — no multi-validator drift.
	delay := prop.UpgradeDelayBlocks
	if floor := effectiveUpgradeDelayFloorBlocks(); delay < floor {
		delay = floor
	}
	rec := &store.UpgradePlanRecord{
		Name:             prop.Name,
		TargetAppVersion: prop.TargetAppVersion,
		ActivationHeight: height + delay,
		BinarySHA256:     prop.BinarySHA256,
		GovernanceDomain: prop.GovernanceDomain,
		LineageRepair:    prop.LineageRepair,
		ProposedAt:       height,
		ProposerID:       proposerID,
	}
	if setErr := app.badgerStore.SetUpgradePlan(rec); setErr != nil {
		return &abcitypes.ExecTxResult{Code: 47, Log: fmt.Sprintf("upgrade propose: persist failed: %v", setErr)}
	}

	app.logger.Info().
		Str("name", prop.Name).
		Uint64("target_app_version", prop.TargetAppVersion).
		Int64("activation_height", rec.ActivationHeight).
		Str("binary_sha256", prop.BinarySHA256).
		Str("proposer_id", proposerID).
		Int64("height", height).
		Time("block_time", blockTime).
		Msg("upgrade plan persisted")

	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf(
		"upgrade plan accepted: name=%s target_app_version=%d activation_height=%d",
		prop.Name, prop.TargetAppVersion, rec.ActivationHeight)}
}

// processUpgradeCancel handles a TxTypeUpgradeCancel transaction. On
// success, deletes the pending UpgradePlan. Refuses if:
//   - no plan is pending (code 48)
//   - the pending plan's name doesn't match (code 48)
//   - the plan's ActivationHeight has already passed (code 48) — cancel
//     after activation has no meaning; use TxTypeUpgradeRevert instead
func (app *SageApp) processUpgradeCancel(parsedTx *tx.ParsedTx, height int64, _ time.Time) *abcitypes.ExecTxResult {
	cancel := parsedTx.UpgradeCancel
	if cancel == nil {
		return &abcitypes.ExecTxResult{Code: 48, Log: "missing upgrade cancel payload"}
	}

	// Verify agent identity on-chain via embedded Ed25519 proof.
	cancellerID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 48, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}

	// app-v8: a pending plan post-fork was approved by a 2/3 quorum, so it must
	// not be deletable by a lone non-admin key (approve needs 2/3, cancel would
	// otherwise need 1). Require admin to cancel post-fork — matching the
	// admin-gated propose path. Gated behind postAppV8Rules (app-v8 OR app-v9) so
	// pre-fork chains replay the single-signer behaviour byte-identically, while an
	// app-v9-without-app-v8 chain still admin-gates cancel.
	if app.postAppV8Rules(height) {
		if !app.isGlobalAdminAgent(cancellerID, height) {
			return &abcitypes.ExecTxResult{Code: 48, Log: "upgrade cancel: under app-v8 only admin agents may cancel a pending upgrade plan"}
		}
	}

	// Validate required fields.
	if cancel.Name == "" {
		return &abcitypes.ExecTxResult{Code: 48, Log: "upgrade cancel: name is required"}
	}

	plan, getErr := app.badgerStore.GetUpgradePlan()
	if getErr != nil || plan == nil {
		return &abcitypes.ExecTxResult{Code: 48, Log: "upgrade cancel: no plan pending"}
	}
	if plan.Name != cancel.Name {
		return &abcitypes.ExecTxResult{Code: 48, Log: fmt.Sprintf(
			"upgrade cancel: name mismatch (pending=%q, cancel=%q)", plan.Name, cancel.Name)}
	}
	if height >= plan.ActivationHeight {
		return &abcitypes.ExecTxResult{Code: 48, Log: fmt.Sprintf(
			"upgrade cancel: too late (height=%d >= activation_height=%d)", height, plan.ActivationHeight)}
	}
	if delErr := app.badgerStore.DeleteUpgradePlan(); delErr != nil {
		return &abcitypes.ExecTxResult{Code: 48, Log: fmt.Sprintf("upgrade cancel: delete failed: %v", delErr)}
	}
	if isAppV20CeremonyPlan(plan) {
		if markerErr := app.badgerStore.DeleteState(appV20LegacyResourceAuditStateKey); markerErr != nil {
			panic(fmt.Sprintf("sage: failed to clear app-v20 audit marker with cancelled plan %s: %v", plan.Name, markerErr))
		}
	}

	app.logger.Info().
		Str("name", cancel.Name).
		Str("canceller_id", cancellerID).
		Str("reason", cancel.Reason).
		Int64("height", height).
		Int64("would_have_activated_at", plan.ActivationHeight).
		Msg("upgrade plan cancelled")

	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf("upgrade plan %q cancelled", cancel.Name)}
}

// processUpgradeRevert handles a TxTypeUpgradeRevert transaction.
//
// Pre-app-v6 (postV8_5Fork false) this is a byte-identical Code-0 no-op stub —
// every block on every chain that exists today replays unchanged. Post-app-v6
// it is an EXPLICIT REJECT (Code 90): a live in-band downgrade is replay-unsafe
// by construction. Clearing a fork gate retroactively flips the execution
// branch of committed blocks H_act+1..H_revert, so their AppHashes no longer
// reproduce on replay → CometBFT halt. True rollback is a forward upgrade plus
// an off-chain snapshot rewind, not a consensus-rule tx. The identity + payload
// validation (Code 49) runs on BOTH branches, before the fork gate, so those
// failures stay byte-identical pre- and post-fork.
func (app *SageApp) processUpgradeRevert(parsedTx *tx.ParsedTx, height int64, _ time.Time) *abcitypes.ExecTxResult {
	revert := parsedTx.UpgradeRevert
	if revert == nil {
		return &abcitypes.ExecTxResult{Code: 49, Log: "missing upgrade revert payload"}
	}

	// Verify agent identity on-chain via embedded Ed25519 proof.
	proposerID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 49, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}

	// Validate required fields.
	if revert.Name == "" {
		return &abcitypes.ExecTxResult{Code: 49, Log: "upgrade revert: name is required"}
	}

	postFork := app.postV8_5Fork(height)
	recordV8_5Branch(postFork)

	if !postFork {
		// Pre-app-v6: byte-identical no-op stub (Code 0, no state mutation).
		app.logger.Info().
			Str("name", revert.Name).
			Uint64("target_app_version", revert.TargetAppVersion).
			Int64("reverting_from_height", revert.RevertingFromHeight).
			Str("proposer_id", proposerID).
			Str("payload_proposer_id", revert.ProposerID).
			Int64("height", height).
			Msg("upgrade revert received (pre-fork stub — no state mutation)")

		return &abcitypes.ExecTxResult{Code: 0, Log: "upgrade tx accepted (pre-fork stub — no state mutation)"}
	}

	// Post-app-v6: reject. An in-band downgrade is replay-unsafe — clearing a
	// fork gate retroactively flips the execution branch of committed blocks
	// H_act+1..H_revert, so their AppHashes no longer reproduce on replay.
	// True rollback = forward upgrade + off-chain snapshot rewind, not a tx.
	app.logger.Warn().
		Str("name", revert.Name).
		Uint64("target_app_version", revert.TargetAppVersion).
		Int64("reverting_from_height", revert.RevertingFromHeight).
		Str("proposer_id", proposerID).
		Int64("height", height).
		Msg("upgrade revert rejected: in-band downgrade is replay-unsafe; use a forward upgrade + snapshot rollback")

	return &abcitypes.ExecTxResult{Code: 90, Log: "upgrade revert: in-band downgrade unsupported (replay-unsafe); use a forward upgrade and off-chain snapshot rollback"}
}

// ---------------------------------------------------------------------------
// v8.0: TxTypeDomainReassign — governance-gated domain ownership recovery
// ---------------------------------------------------------------------------
//
// Recovery primitive for domains that have been owner-captured (e.g. by a
// rogue first-writer after a chain reset). Authorized via a previously
// executed GovOpDomainReassign proposal that required a 3/4 supermajority
// (see governance.ThresholdFor). Reuses BadgerStore.TransferDomain — the
// proposal+supermajority+admin gate is the long-missing authorized caller
// referenced at TransferDomain's docstring.
//
// Error code allocation 80–88. 50 is reserved for Fix 2 (shared-domain
// grant rejection); 47–49 are upgrade-machinery codes.
//
// processDomainReassign is fork-gated. Pre-fork it returns Code 10
// ("unknown tx type") — symmetric with CheckTx's pre-fork gate, so the
// pre-fork replay AppHash is byte-identical to v7.1.1 (no state mutation,
// no nonce burn since FinalizeBlock only burns nonce on Code 0).

func (app *SageApp) processDomainReassign(parsedTx *tx.ParsedTx, height int64, blockTime time.Time) *abcitypes.ExecTxResult {
	postFork := app.postV8Fork(height)
	recordV8Branch(postFork)
	if !postFork {
		return &abcitypes.ExecTxResult{Code: 10, Log: "unknown tx type"}
	}
	req := parsedTx.DomainReassign
	if req == nil {
		return &abcitypes.ExecTxResult{Code: 80, Log: "missing DomainReassign payload"}
	}
	if app.postAppV23Rules(height) {
		if err := store.ValidateAppV23DomainName(req.Domain); err != nil {
			return &abcitypes.ExecTxResult{Code: 80, Log: "domain reassign: invalid domain: " + err.Error()}
		}
		if req.ParentDomain != "" {
			if err := store.ValidateAppV23DomainName(req.ParentDomain); err != nil {
				return &abcitypes.ExecTxResult{Code: 80, Log: "domain reassign: invalid parent domain: " + err.Error()}
			}
		}
	}

	// Verify agent identity on-chain via embedded Ed25519 proof.
	senderID, err := app.verifyCurrentAgentIdentity(parsedTx, height)
	if err != nil {
		return &abcitypes.ExecTxResult{Code: 33, Log: fmt.Sprintf("agent identity verification failed: %v", err)}
	}

	// Submitter must be a chain admin — this is the recovery primitive
	// gate. Defence in depth alongside the governance supermajority: the
	// proposal already required 3/4 of validators to accept, but we keep
	// the admin requirement on the execution tx so a non-admin can't race
	// in with an executed proposal ID after the proposer goes offline.
	if !app.isGlobalAdminAgent(senderID, height) {
		return &abcitypes.ExecTxResult{Code: 80, Log: "domain reassign: only admin agents can execute reassignment"}
	}

	// Load and validate the linked proposal.
	prop, err := app.govEngine.LoadProposal(req.ProposalID)
	if err != nil || prop == nil {
		return &abcitypes.ExecTxResult{Code: 81, Log: fmt.Sprintf("proposal not found: %s", req.ProposalID)}
	}
	if prop.Status != governance.StatusExecuted {
		return &abcitypes.ExecTxResult{Code: 82, Log: fmt.Sprintf("proposal not executed (status=%s)", prop.Status)}
	}
	if prop.Operation != governance.OpDomainReassign {
		return &abcitypes.ExecTxResult{Code: 82, Log: fmt.Sprintf("wrong operation type: got %d, want %d (OpDomainReassign)", prop.Operation, governance.OpDomainReassign)}
	}

	// Body match — the executing tx must reproduce the proposal's payload
	// exactly. Prevents an admin from substituting a different reassign
	// target after the supermajority has approved a specific one.
	var payload tx.DomainReassign
	if jsonErr := json.Unmarshal(prop.Payload, &payload); jsonErr != nil {
		return &abcitypes.ExecTxResult{Code: 83, Log: fmt.Sprintf("proposal payload decode: %v", jsonErr)}
	}
	if payload.Domain != req.Domain || payload.NewOwnerID != req.NewOwnerID || payload.OpenToShared != req.OpenToShared {
		return &abcitypes.ExecTxResult{Code: 83, Log: "proposal body mismatch (domain/new_owner/open_to_shared)"}
	}
	if app.postAppV26Rules(height) &&
		(payload.ParentDomain != req.ParentDomain || payload.ExpectedOwnerID != req.ExpectedOwnerID) {
		return &abcitypes.ExecTxResult{Code: 83, Log: "proposal body mismatch (parent_domain/expected_owner)"}
	}
	if app.postAppV22Rules(height) {
		if isRoot, rootErr := app.appV23IsRootIdentity(req.NewOwnerID, height); rootErr != nil || isRoot {
			return appV23ControlDenied()
		}
		if !isCanonicalAgentID(req.NewOwnerID) {
			return &abcitypes.ExecTxResult{Code: 80, Log: fmt.Sprintf(
				"domain reassign: new owner %q is not a canonical agent identity",
				shortConsensusID(req.NewOwnerID),
			)}
		}
		newOwner, ownerErr := app.badgerStore.GetRegisteredAgent(req.NewOwnerID)
		if ownerErr != nil || newOwner == nil || newOwner.AgentID != req.NewOwnerID {
			return &abcitypes.ExecTxResult{Code: 80, Log: fmt.Sprintf(
				"domain reassign: new owner %s is not a registered on-chain agent",
				shortConsensusID(req.NewOwnerID),
			)}
		}
	}

	// Consumed-once check: a proposal authorizes exactly one execution.
	consumedKey := "gov:proposal:" + req.ProposalID + ":consumed"
	consumed, _ := app.badgerStore.GetState(consumedKey)
	if len(consumed) > 0 {
		return &abcitypes.ExecTxResult{Code: 84, Log: "proposal already consumed"}
	}

	// TTL — proposals stay executable for 2× the default expiry window.
	// After that the admin must re-propose, so stale recovery decisions
	// don't sit on the shelf indefinitely.
	if height > prop.CreatedHeight+2*governance.DefaultExpiryBlocks {
		return &abcitypes.ExecTxResult{Code: 85, Log: fmt.Sprintf(
			"proposal stale: created=%d, current=%d, ttl=%d blocks",
			prop.CreatedHeight, height, 2*governance.DefaultExpiryBlocks)}
	}

	// Existence + parent consistency.
	existingOwner, existingParent, existingCreatedHeight, domErr := app.badgerStore.GetDomainOwnerAndMeta(req.Domain)
	if domErr != nil {
		return &abcitypes.ExecTxResult{Code: 86, Log: fmt.Sprintf("domain not found: %s", req.Domain)}
	}
	if app.postAppV26Rules(height) {
		if req.ExpectedOwnerID == "" {
			return &abcitypes.ExecTxResult{Code: 87, Log: "domain reassign: expected owner is required under app-v26"}
		}
		if req.ExpectedOwnerID != existingOwner {
			return &abcitypes.ExecTxResult{Code: 87, Log: fmt.Sprintf(
				"domain owner changed: expected=%s current=%s",
				shortConsensusID(req.ExpectedOwnerID), shortConsensusID(existingOwner),
			)}
		}
	}
	if req.ParentDomain != "" && req.ParentDomain != existingParent {
		return &abcitypes.ExecTxResult{Code: 87, Log: fmt.Sprintf(
			"parent mismatch: tx=%q, existing=%q", req.ParentDomain, existingParent)}
	}
	parent := req.ParentDomain
	if parent == "" {
		parent = existingParent
	}
	if app.postAppV20Fork(height) && !app.postAppV26Rules(height) {
		grantCount, exceeded, countErr := app.badgerStore.CountGrantsByDomainUpTo(req.Domain, maxAppV20DomainReassignGrantPurge)
		if countErr != nil {
			return &abcitypes.ExecTxResult{Code: 89, Log: fmt.Sprintf("grant invalidation preflight failed: %v", countErr)}
		}
		if exceeded {
			return &abcitypes.ExecTxResult{Code: 89, Log: fmt.Sprintf(
				"domain has at least %d grants; app-v20 reassignment limit is %d — revoke grants before retrying",
				grantCount, maxAppV20DomainReassignGrantPurge,
			)}
		}
	}

	// Execute the transfer — chain-authoritative. App-v23 preserves every
	// active local principal's required home-domain invariant atomically and
	// folds dynamic shared-domain promotion into the same guarded write.
	var transferErr error
	purged := 0
	if app.postAppV26Rules(height) {
		purged, transferErr = app.badgerStore.TransferDomainAppV26CAS(
			req.Domain, req.NewOwnerID, parent, req.ExpectedOwnerID,
			req.ProposalID, height, req.OpenToShared,
			maxAppV20DomainReassignGrantPurge,
		)
	} else if app.postAppV23Rules(height) {
		transferErr = app.badgerStore.TransferDomainAppV23(
			req.Domain, req.NewOwnerID, parent, height, req.OpenToShared,
		)
	} else {
		transferErr = app.badgerStore.TransferDomain(req.Domain, req.NewOwnerID, parent, height)
	}
	if transferErr != nil {
		if errors.Is(transferErr, store.ErrAppV26DomainOwnerChanged) {
			return &abcitypes.ExecTxResult{Code: 87, Log: "domain owner changed during transfer"}
		}
		if errors.Is(transferErr, store.ErrAppV26DomainOwnerUnchanged) {
			return &abcitypes.ExecTxResult{Code: 87, Log: "current owner and target agent cannot be the same"}
		}
		if errors.Is(transferErr, store.ErrAppV26GrantLimitExceeded) {
			return &abcitypes.ExecTxResult{Code: 89, Log: fmt.Sprintf(
				"domain has more than %d grants; app-v20 reassignment limit is %d — revoke grants before retrying",
				maxAppV20DomainReassignGrantPurge, maxAppV20DomainReassignGrantPurge,
			)}
		}
		return &abcitypes.ExecTxResult{Code: 88, Log: fmt.Sprintf("transfer failed: %v", transferErr)}
	}

	// Invalidate ALL grants on the domain — the previous owner's
	// chain-of-trust does not survive the reassignment. The new owner
	// must re-grant explicitly. App-v26 performs this in the same transaction
	// as the owner CAS/history/shared-state change; historical replay retains
	// the old two-step behavior.
	if !app.postAppV26Rules(height) {
		var purgeErr error
		purged, purgeErr = app.badgerStore.DeleteGrantsByDomain(req.Domain)
		if purgeErr != nil {
			app.logger.Error().Err(purgeErr).Str("domain", req.Domain).Msg("failed to purge grants on domain reassignment")
			// Historical behavior: transfer already committed and grant cleanup
			// remains best-effort. App-v26 never enters this branch.
		}
	}

	// Optionally promote the domain to shared via the on-chain sentinel.
	// post-fork isSharedDomain reads this key and treats the domain as
	// catch-all-writable.
	if req.OpenToShared && !app.postAppV23Rules(height) {
		if shErr := app.badgerStore.SetSharedDomain(req.Domain); shErr != nil {
			app.logger.Error().Err(shErr).Str("domain", req.Domain).Msg("failed to set shared_domain sentinel")
		}
	}

	// Mark proposal consumed — one-shot semantics.
	if !app.postAppV26Rules(height) {
		if cErr := app.badgerStore.SetState(consumedKey, []byte{1}); cErr != nil {
			app.logger.Error().Err(cErr).Str("proposal_id", req.ProposalID).Msg("failed to mark proposal consumed")
		}
	}

	// Mirror the new ownership to the offchain store. The chain is
	// authoritative for owner reads (see v7.5.3); the mirror is advisory
	// for ops/analytics. InsertDomain is ON CONFLICT DO NOTHING in SQLite
	// today, so the mirror's owner column will lag — that's acceptable
	// for v8.0; a follow-up commit can add an UpsertDomain path if
	// dashboards need eventual consistency.
	pendingCreatedHeight := height
	if app.postAppV26Rules(height) {
		pendingCreatedHeight = existingCreatedHeight
	}
	app.pendingWrites = append(app.pendingWrites, pendingWrite{
		writeType: "domain_register",
		data: &store.DomainEntry{
			DomainName:    req.Domain,
			OwnerAgentID:  req.NewOwnerID,
			ParentDomain:  parent,
			CreatedHeight: pendingCreatedHeight,
			CreatedAt:     blockTime,
		},
	})

	app.logger.Info().
		Str("domain", req.Domain).
		Str("previous_owner", existingOwner).
		Str("new_owner", shortConsensusID(req.NewOwnerID)).
		Str("proposal_id", req.ProposalID).
		Bool("open_to_shared", req.OpenToShared).
		Int("purged_grants", purged).
		Int64("height", height).
		Msg("domain reassigned via governance")

	return &abcitypes.ExecTxResult{Code: 0, Log: fmt.Sprintf(
		"domain reassigned: %s -> %s (purged %d grants, open_to_shared=%t)",
		req.Domain, req.NewOwnerID, purged, req.OpenToShared)}
}

// applyGovernanceProposal applies an executed governance proposal to the validator set
// and returns a CometBFT ValidatorUpdate. Called from FinalizeBlock post-processing.
func (app *SageApp) applyGovernanceProposal(proposal *governance.ProposalState, height int64) (*abcitypes.ValidatorUpdate, error) {
	// app-v8: an executed OpUpgrade proposal persists the pending UpgradePlan
	// (no validator-set effect, no target pubkey). MUST be dispatched BEFORE
	// the validator-set pubkey derivation below — its 32-byte guard would
	// otherwise reject this proposal (TargetID="app-v<N>" is not a hex pubkey)
	// and the upgrade would silently never activate after quorum. Gated behind
	// postAppV8Fork: pre-fork an op==5 proposal (which could only have been
	// created by the generic gov path on a chain that predates this gate) falls
	// through to the unknown-op error below, exactly as it did before app-v8 —
	// so historical replay stays byte-identical.
	if proposal.Operation == governance.OpUpgrade && app.postAppV8Rules(height) {
		return nil, app.applyUpgradeProposal(proposal, height)
	}

	// app-v16: OpMemoryDomainRepair applies its {memory_id → domain} backfill
	// directly at proposal execution (like OpUpgrade — no validator-set effect and
	// no 32-byte pubkey target, so it MUST be dispatched BEFORE the pubkey derivation
	// below, whose length guard would otherwise reject it). Gated behind
	// postAppV16Rules so a pre-fork op==6 proposal (creatable only via the generic
	// gov path on a chain predating this gate) falls through to the unknown-op error
	// below exactly as before — historical replay stays byte-identical.
	if proposal.Operation == governance.OpMemoryDomainRepair && app.postAppV16Rules(height) {
		return nil, app.applyMemoryDomainRepair(proposal, height)
	}

	// app-v24: the repair target is a domain-separated payload digest, not a
	// validator key. Dispatch before target-pubkey derivation and retain op 9's
	// historical unknown-operation behavior before the strict H+1 boundary.
	if proposal.Operation == governance.OpMemoryHashReanchor && app.postAppV24Rules(height) {
		return nil, app.applyMemoryHashReanchor(proposal, height)
	}
	if proposal.Operation == governance.OpMemoryLegacyAdopt && app.postAppV25Rules(height) {
		return nil, app.applyMemoryLegacyAdoption(proposal, height)
	}
	if proposal.Operation == governance.OpDomainContinuityAdopt && app.postAppV25Rules(height) {
		return nil, app.applyDomainContinuityAdoption(proposal, height)
	}
	if proposal.Operation == governance.OpMemoryTaint &&
		app.postAppV30Fork(height) &&
		proposal.CreatedHeight > app.appV30AppliedHeight {
		return nil, app.applyAppV30TaintProposal(proposal, height)
	}

	// app-v20: quorum execution directly installs the exact scope record voted
	// on by validators. Dispatch before validator pubkey derivation because the
	// TargetID is a scope ID, not an Ed25519 key. Before the fork op==8 retains
	// the historical unknown-op path for byte-identical replay.
	if proposal.Operation == governance.OpScopeAction && app.postAppV20Fork(height) {
		return nil, app.applyScopeProposal(proposal, height)
	}

	// OpDomainReassign has NO validator-set effect: the transfer is applied by the
	// separate DomainReassign tx (processDomainReassign), not here. Return cleanly
	// so it does not fall through to the validator-pubkey derivation below, whose
	// hex.DecodeString would fail on the domain-name target and log a spurious
	// "failed to apply governance proposal" ERR on every reassign. AppHash-neutral
	// and ungated: the caller appends a validator update ONLY on (err==nil &&
	// update!=nil), so both this clean (nil,nil) return and the prior (nil,error)
	// path append nothing - identical valUpdates and pendingWrites, so historical
	// replay stays byte-identical; the only change is the absence of the error log.
	if proposal.Operation == governance.OpDomainReassign {
		return nil, nil
	}
	if app.postAppV20Fork(height) && isValidatorSetGovernanceOperation(proposal.Operation) {
		if err := app.validateAppV20ValidatorOperation(
			proposal.Operation,
			proposal.TargetID,
			proposal.TargetPubKey,
			proposal.TargetPower,
		); err != nil {
			return nil, fmt.Errorf("app-v20 validator proposal validation: %w", err)
		}
	}

	pubKeyBytes := proposal.TargetPubKey
	if len(pubKeyBytes) == 0 {
		// Derive from target ID (which is hex-encoded pubkey for non-app validators)
		decoded, err := hex.DecodeString(proposal.TargetID)
		if err != nil {
			return nil, fmt.Errorf("cannot derive pubkey from target ID %s: %w", proposal.TargetID, err)
		}
		pubKeyBytes = decoded
	}

	if len(pubKeyBytes) != 32 {
		return nil, fmt.Errorf("invalid Ed25519 public key length: %d", len(pubKeyBytes))
	}

	// Build the CometBFT ValidatorUpdate using protobuf types directly.
	protoKey := cryptoproto.PublicKey{
		Sum: &cryptoproto.PublicKey_Ed25519{Ed25519: pubKeyBytes},
	}

	switch proposal.Operation {
	case governance.OpAddValidator:
		// Add to in-memory validator set.
		info := &validator.ValidatorInfo{
			ID:        proposal.TargetID,
			PublicKey: pubKeyBytes,
			Power:     proposal.TargetPower,
		}
		if err := app.validators.AddValidator(info); err != nil {
			// Validator might already exist from a previous run — update power instead.
			app.logger.Warn().Err(err).Msg("add validator failed, attempting power update")
			if upErr := app.validators.UpdatePower(proposal.TargetID, proposal.TargetPower); upErr != nil {
				return nil, fmt.Errorf("add/update validator: %w", upErr)
			}
		}

		// Persist updated validator set.
		if err := app.persistValidators(app.postAppV20Fork(height)); err != nil {
			return nil, fmt.Errorf("persist added validator set: %w", err)
		}

		app.logger.Info().
			Str("validator", proposal.TargetID).
			Int64("power", proposal.TargetPower).
			Int64("height", height).
			Msg("validator added via governance")

		return &abcitypes.ValidatorUpdate{PubKey: protoKey, Power: proposal.TargetPower}, nil

	case governance.OpRemoveValidator:
		if err := app.validators.RemoveValidator(proposal.TargetID); err != nil {
			return nil, fmt.Errorf("remove validator: %w", err)
		}

		if err := app.persistValidators(app.postAppV20Fork(height)); err != nil {
			return nil, fmt.Errorf("persist removed validator set: %w", err)
		}

		app.logger.Info().
			Str("validator", proposal.TargetID).
			Int64("height", height).
			Msg("validator removed via governance")

		return &abcitypes.ValidatorUpdate{PubKey: protoKey, Power: 0}, nil

	case governance.OpUpdatePower:
		if err := app.validators.UpdatePower(proposal.TargetID, proposal.TargetPower); err != nil {
			return nil, fmt.Errorf("update power: %w", err)
		}

		if err := app.persistValidators(app.postAppV20Fork(height)); err != nil {
			return nil, fmt.Errorf("persist updated validator powers: %w", err)
		}

		app.logger.Info().
			Str("validator", proposal.TargetID).
			Int64("power", proposal.TargetPower).
			Int64("height", height).
			Msg("validator power updated via governance")

		return &abcitypes.ValidatorUpdate{PubKey: protoKey, Power: proposal.TargetPower}, nil

	case governance.OpDomainReassign:
		// No validator-set effect at acceptance — the actual reassignment
		// runs in a follow-up TxTypeDomainReassign that the admin submits
		// after the proposal reaches Status=Executed. Returning (nil, nil)
		// keeps FinalizeBlock from emitting a spurious "failed to apply
		// governance proposal" log on every successful 3/4 supermajority
		// for a domain-reassign proposal.
		return nil, nil

	default:
		return nil, fmt.Errorf("unknown governance operation: %d", proposal.Operation)
	}
}

func (app *SageApp) requireScopeValidatorRemovalReady(validatorID string) error {
	drain, err := app.badgerStore.GetScopeValidatorDrain(validatorID)
	if err != nil {
		return err
	}
	if drain.Ready() {
		return nil
	}
	parts := make([]string, 0, 2)
	if len(drain.ActiveScopeIDs) > 0 {
		parts = append(parts, "active scope memberships ["+strings.Join(drain.ActiveScopeIDs, ",")+"]")
	}
	if len(drain.PendingMemoryIDs) > 0 {
		parts = append(parts, "pending scoped ballots ["+strings.Join(drain.PendingMemoryIDs, ",")+"]")
	}
	return fmt.Errorf("validator %q still has %s; update or retire its scopes and resolve every pinned ballot before removal", validatorID, strings.Join(parts, " and "))
}

// applyMemoryDomainRepair executes an OpMemoryDomainRepair (app-v16) proposal: it
// backfills the on-chain memdomain: record for legacy memories that predate app-v8.4
// (and so never received one), from the supermajority-attested {memory_id, domain}
// payload. Idempotent and defensive: it writes SetMemoryDomain ONLY for a memory that
// (a) exists on-chain (GetMemoryHash succeeds — skips a bogus/never-submitted ID) and
// (b) has no domain recorded yet (skips one already domained), and it never
// overwrites. Iteration is in payload order, which is byte-identical across replicas
// (same proposal payload), so no explicit sort is needed for determinism; every input
// is committed Badger state + the payload bytes, so each replica computes the same
// writes and the AppHash stays in lockstep. Dispatched from applyGovernanceProposal
// under postAppV16Rules.
func (app *SageApp) applyMemoryDomainRepair(proposal *governance.ProposalState, height int64) error {
	var entries []tx.MemoryDomainRepairEntry
	if err := json.Unmarshal(proposal.Payload, &entries); err != nil {
		return fmt.Errorf("memory domain repair: decode payload: %w", err)
	}
	repaired := 0
	for _, e := range entries {
		if e.MemoryID == "" || e.Domain == "" {
			continue
		}
		// Existence: only a real, submitted memory gets a domain. GetMemoryHash
		// errors on an unknown ID — skip it (never fabricate authorization state).
		if _, _, hErr := app.badgerStore.GetMemoryHash(e.MemoryID); hErr != nil {
			continue
		}
		// Idempotent: repair only fills the gap — never overwrite an existing domain.
		existing, dErr := app.badgerStore.GetMemoryDomain(e.MemoryID)
		if dErr != nil {
			return fmt.Errorf("memory domain repair: domain lookup %s: %w", e.MemoryID, dErr)
		}
		if existing != "" {
			continue
		}
		// The target domain must already be REGISTERED (have an owner). This (a)
		// keeps the backfill honest — a legacy memory's domain was auto-registered
		// at its original submit, so the real target always resolves — and (b) closes
		// a capture hole: repairing into an unregistered/shared domain would leave the
		// memory owned by nobody, so whoever registered that domain NEXT would inherit
		// deprecate authority over it. Deterministic committed-state read → AppHash-safe.
		if owner, ownErr := app.badgerStore.GetDomainOwner(e.Domain); ownErr != nil || owner == "" {
			continue
		}
		if err := app.badgerStore.SetMemoryDomain(e.MemoryID, e.Domain); err != nil {
			return fmt.Errorf("memory domain repair: set domain %s: %w", e.MemoryID, err)
		}
		repaired++
	}
	app.logger.Info().
		Str("proposal_id", proposal.ProposalID).
		Int("entries", len(entries)).
		Int("repaired", repaired).
		Int64("height", height).
		Msg("app-v16 memory domain repair applied")
	return nil
}

// persistValidators saves the current validator set to BadgerDB. app-v20 uses
// a complete replacement so a removed validator's old key cannot resurrect on
// restart. Historical blocks retain the upsert-only encoding for replay parity.
func (app *SageApp) persistValidators(replace bool) error {
	valMap := make(map[string]int64)
	for _, v := range app.validators.GetAll() {
		valMap[v.ID] = v.Power
	}
	if replace {
		return app.badgerStore.ReplaceValidators(valMap)
	}
	return app.badgerStore.SaveValidators(valMap)
}

// opToString converts a governance ProposalOp to a human-readable string.
func opToString(op governance.ProposalOp) string {
	switch op {
	case governance.OpAddValidator:
		return "add_validator"
	case governance.OpRemoveValidator:
		return "remove_validator"
	case governance.OpUpdatePower:
		return "update_power"
	case governance.OpDomainReassign:
		return "domain_reassign"
	case governance.OpUpgrade:
		return "upgrade"
	case governance.OpMemoryDomainRepair:
		return "memory_domain_repair"
	case governance.OpScopeAction:
		return "scope_action"
	case governance.OpMemoryHashReanchor:
		return appV24MemoryHashReanchorOperationName
	case governance.OpMemoryLegacyAdopt:
		return appV25MemoryLegacyAdoptionOperationName
	case governance.OpDomainContinuityAdopt:
		return appV25DomainContinuityOperationName
	case governance.OpMemoryTaint:
		return "memory_taint"
	default:
		return fmt.Sprintf("unknown_%d", op)
	}
}

// governanceOperationName keeps the off-chain projection replay-compatible:
// before app-v20, op==8 was unknown and must retain its historical label even
// though the upgraded binary knows the future operation name.
func (app *SageApp) governanceOperationName(op governance.ProposalOp, height int64) string {
	if op == governance.OpScopeAction && !app.postAppV20Fork(height) {
		return fmt.Sprintf("unknown_%d", op)
	}
	if op == governance.OpMemoryHashReanchor && !app.postAppV24Rules(height) {
		return fmt.Sprintf("unknown_%d", op)
	}
	if op == governance.OpMemoryLegacyAdopt && !app.postAppV25Rules(height) {
		return fmt.Sprintf("unknown_%d", op)
	}
	if op == governance.OpDomainContinuityAdopt && !app.postAppV25Rules(height) {
		return fmt.Sprintf("unknown_%d", op)
	}
	if op == governance.OpMemoryTaint && !app.postAppV30Fork(height) {
		return fmt.Sprintf("unknown_%d", op)
	}
	return opToString(op)
}

// voteDecisionToGovString converts a tx.VoteDecision to governance vote string.
func voteDecisionToGovString(d tx.VoteDecision) string {
	switch d {
	case tx.VoteDecisionAccept:
		return "accept"
	case tx.VoteDecisionReject:
		return "reject"
	case tx.VoteDecisionAbstain:
		return "abstain"
	default:
		return ""
	}
}
