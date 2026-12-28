package rest

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/cors"
	"github.com/rs/zerolog"

	"github.com/l33tdawg/sage/api/rest/middleware"
	"github.com/l33tdawg/sage/internal/auth"
	"github.com/l33tdawg/sage/internal/embedding"
	"github.com/l33tdawg/sage/internal/federation"
	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/metrics"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/internal/tx"
)

// Server is the SAGE REST API server.
// EventCallback is a function that receives event notifications (type, memoryID, domain, content, data).
// Used to bridge REST API events to the dashboard SSE broadcaster.
// The data parameter carries rich detail (e.g., retrieved memory list for recall events).
type EventCallback func(eventType, memoryID, domain, content string, data any)

type Server struct {
	privateMedia atomic.Pointer[store.PrivateMediaStore]

	router      chi.Router
	cometbftRPC string
	store       store.MemoryStore
	scoreStore  store.ValidatorScoreStore
	badgerStore *store.BadgerStore // On-chain state for access control
	accessStore store.AccessStore  // PostgreSQL access control queries
	orgStore    store.OrgStore     // Organization and federation queries
	agentStore  store.AgentStore   // Network agent registry (domain access enforcement)
	// orgEnrollTokens resolves org fleet-enrollment bearer tokens for
	// POST /v1/org/{org_id}/enroll. NewServer wires it when the store implements
	// the lookup; the handler reports 503 while nil. See org_enroll_handler.go.
	orgEnrollTokens orgEnrollTokenStore
	// orgPolicyState is the node-local (SQLite, never Badger/AppHash) store for
	// org enrollment outcomes, accepted policy chains and equivocation notices.
	orgPolicyState orgPolicyStateStore
	health         *metrics.HealthChecker
	logger         zerolog.Logger
	httpServer     *http.Server
	signingKey     ed25519.PrivateKey // Node-level key for signing on-chain txs
	// validatorSigningKeyConfigured is true only when signingKey came from the
	// live CometBFT priv-validator key (environment or explicit runtime wiring).
	// The legacy random fallback keeps non-governance embedded/test callers
	// source-compatible, but governance always fails closed unless this is true.
	validatorSigningKeyConfigured bool
	embedder                      embedding.Provider // Embedding provider (Ollama or hash)
	OnEvent                       EventCallback      // Optional: called when notable events occur
	messageNotifier               func(AgentMessageNotification)
	messageWakeMu                 sync.Mutex
	messageWake                   *messageWakeBroker
	messageWakeHeartbeat          time.Duration // zero uses the production default; tests may shorten it
	messageStorage                messageStorageBinding
	suppCache                     SuppCacheWriter // Bridges off-chain data (embeddings) to ABCI for consensus-first writes
	mempool                       *mempoolSampler // TTL-cached CometBFT mempool depth for backpressure signals
	taskIdempotencyMu             sync.Mutex
	taskIdempotencyLocks          map[string]*taskIdempotencyLock
	// federationProbeSem is shared by every request served by this node. A
	// request-local worker pool alone lets several agents multiply outbound
	// status/directory probes; this process-wide budget keeps peer pressure
	// bounded even across concurrent MCP clients.
	federationProbeSem chan struct{}
	// federationProbeBudget bounds total outbound discovery calls across
	// distinct queries; the semaphore alone bounds only simultaneous calls.
	federationProbeBudget *federationProbeRateBudget
	// federationAvailability coalesces identical caller-scoped discovery calls
	// and briefly reuses their already-filtered response. The key includes the
	// signed caller and query, so authorization results never cross principals.
	federationAvailability *federationAvailabilityCache

	// nodeOperatorID is the hex-encoded ed25519 public key of the local
	// node operator (~/.sage/agent.key). When a request's X-Agent-ID
	// matches this value, the caller is presumed to be the node operator
	// and bypasses agent-isolation RBAC: the operator owns the node, so
	// the cross-agent visibility filter doesn't apply to them. Other
	// access gates (per-domain, classification) still run.
	// Empty string disables the bypass entirely (preserves pre-v7.1 behaviour).
	nodeOperatorID string

	// governanceOperatorID is deliberately separate from nodeOperatorID: read
	// visibility bypass and authority to make this validator mutate governance
	// are distinct capabilities. Empty disables every REST governance mutation.
	governanceOperatorID string
	// governanceDomainFn returns the consensus-derived app-v20 chain domain.
	// It is read for every governance mutation so a restored/state-synced node
	// never serves an authorization against stale process-local context.
	governanceDomainFn func() string

	// PreValidateFunc runs the per-node validation checks without on-chain submission.
	// Set during node startup. Returns per-check results.
	PreValidateFunc func(content, contentHash, domain, memType string, confidence float64) []PreValidateResult

	// postV8ForkFn is the off-consensus advisory accessor for the v8.0
	// access-control fork gate. REST handlers can't carry a deterministic
	// block height, so they consult this dynamic predicate (which the
	// SageApp populates from its cached chain height) every time they
	// invoke a fork-aware access check. nil means "pre-fork everywhere",
	// preserving v7.1.1-equivalent behaviour for callers that don't wire
	// the fork gate (e.g. tests, older deployments).
	postV8ForkFn func() bool

	// postV17ForNextTxFn reports whether a transaction broadcast now will
	// execute under app-v17 rules. Unlike the v8 read-side accessor, this flips
	// immediately after the activation block commits so delegated REST
	// transactions carry the proof envelope before their first eligible block.
	// nil preserves the legacy wire encoding used by tests and pre-v17 nodes.
	postV17ForNextTxFn func() bool
	// postV20ForNextTxFn prevents operator surfaces from constructing a scope
	// proposal before app-v20 consensus can apply it. nil is fail-closed.
	postV20ForNextTxFn func() bool
	// postV22ForNextTxFn gates construction of consensus-enforced agent
	// capability masks. nil is fail-closed.
	postV22ForNextTxFn func() bool
	// postV23ForNextTxFn gates local enrollment, mutable roles, and Access
	// Group-derived read authority. nil preserves the historical REST policy.
	postV23ForNextTxFn func() bool
	// postV27ForNextTxFn gates canonical omitted task-status normalization.
	postV27ForNextTxFn func() bool
	// postV30ForNextTxFn gates authenticated derived_from submission.
	postV30ForNextTxFn func() bool
	// appV23RootKeyResolver is the local-only CEREBRUM broker seam. It resolves
	// the exact current root credential without exposing it to the caller, so a
	// promoted Admin's authenticated request can receive an action-bound,
	// height-bounded countersignature before the validator signs the outer tx.
	// nil makes promoted-Admin transaction construction fail closed.
	appV23RootKeyResolver func(string) (ed25519.PrivateKey, bool)

	// federation is the v11 OFF-consensus transport (recall proxy, co-commit
	// receipt exchange, cross-fed agreement setup). nil disables every
	// federation surface — handlers 501 and the recall merge is skipped, so
	// unwired deployments/tests behave exactly pre-v11.
	federation FederationService

	// embeddingRepairMu gates the retry of rows previously tagged 'error'.
	// Resetting that tag on every 30-second pass turns one provider timeout
	// into an endless retry loop against the same large input.
	embeddingRepairMu       sync.Mutex
	lastEmbeddingErrorReset time.Time
}

// AgentMessageNotification is metadata-only best-effort wake-up data for an
// already connected exact-recipient MCP SSE session. It is not delivery,
// read, presence, or workflow evidence and deliberately excludes content.
type AgentMessageNotification struct {
	RecipientAgentID string    `json:"-"`
	MessageID        string    `json:"message_id"`
	FromAgent        string    `json:"from_agent"`
	SentAt           time.Time `json:"sent_at"`
}

// SetMessageNotifier attaches the optional local HTTP-MCP SSE wake-up bridge.
// Streamable HTTP, stdio, and nodes without HTTP MCP leave this unset.
func (s *Server) SetMessageNotifier(notify func(AgentMessageNotification)) {
	s.messageNotifier = notify
}

// FederationService is the slice of the federation.Manager the REST layer
// consumes. An interface so handler tests can fake peers without TLS.
type FederationService interface {
	FanOutRecall(ctx context.Context, targets []string, qr *federation.QueryRequest) []federation.PeerRecallOutcome
	DeliverReceipts(ctx context.Context, sharedID string, height, commitTime int64) map[string]federation.DeliveryResult
	// StageRemoteCA writes the remote CA to a pending sidecar and returns its
	// pin plus commit/rollback closures; the JOIN handler commits only after
	// the terms tx is authorized on-chain (so an unauthorized set can't
	// overwrite a live agreement's CA).
	StageRemoteCA(remoteChainID string, caPEM []byte) (pin []byte, commit func() error, rollback func(), err error)
	PeerStatus(ctx context.Context, remoteChainID string) (*federation.StatusResponse, error)
	LocalChainID() string

	// v11 JOIN ceremony drivers (off-consensus; the operator half). Host side:
	HostCreate(hostEndpoint string) (*federation.HostCreateResult, error)
	HostScanReturn(sessionID, returnURI string) error
	HostSessionStatus(sessionID string) (*federation.HostSessionView, error)
	HostApprove(sessionID, typedCode string, grant federation.ScopeWire) error
	HostAbort(sessionID string) error
	// Guest side:
	GuestScan(ctx context.Context, uri, guestEndpoint string) (*federation.GuestScanResult, error)
	GuestRequest(ctx context.Context, sessionID, guestEndpoint string, scope federation.ScopeWire) (*federation.GuestRequestResult, error)
	GuestConfirm(ctx context.Context, sessionID, guestEndpoint string, hostScope federation.ScopeWire) (string, error)

	// v11.5 domain sync: per-peer anti-entropy bookkeeping for the status surface.
	SyncReconcileInfo(remoteChainID string) (federation.SyncReconcileStatus, bool)
}

// SuppCacheWriter is the interface the REST server uses to store supplementary data
// for the ABCI app to pick up during FinalizeBlock. Implemented by abci.SupplementaryCache.
type SuppCacheWriter interface {
	Put(memoryID string, data *memory.SupplementaryData)
}

// SuppCacheLifetimeWriter is implemented by supplementary bridges that can
// retain a staged record for the full commit-confirmation window. Task
// assignment is off-chain projection data: expiring it while
// broadcast_tx_commit is still waiting would commit an unassigned task.
type SuppCacheLifetimeWriter interface {
	PutFor(memoryID string, data *memory.SupplementaryData, retainFor time.Duration)
}

// PreValidateResult holds one validator's pre-validation result.
type PreValidateResult struct {
	Validator string `json:"validator"`
	Decision  string `json:"decision"`
	Reason    string `json:"reason"`
}

// NewServer creates a new REST API server.
// It loads the node's signing key from VALIDATOR_KEY_FILE env var (CometBFT
// priv_validator_key.json format). A random compatibility key is retained for
// older embedded callers when the file is absent or invalid, but governance
// mutations remain disabled until a real validator key is explicitly wired.
func NewServer(cometbftRPC string, memStore store.MemoryStore, scoreStore store.ValidatorScoreStore, badgerStore *store.BadgerStore, health *metrics.HealthChecker, logger zerolog.Logger, embedProvider embedding.Provider) *Server {
	signingKey, signingKeyConfigured := loadValidatorSigningKey(logger)

	// Type-assert memStore to AccessStore if possible (PostgresStore implements both)
	var accessStore store.AccessStore
	if as, ok := memStore.(store.AccessStore); ok {
		accessStore = as
	}

	// Type-assert memStore to OrgStore if possible (PostgresStore implements all three)
	var orgStore store.OrgStore
	if os, ok := memStore.(store.OrgStore); ok {
		orgStore = os
	}

	// Type-assert memStore to AgentStore for domain access enforcement
	var agentStore store.AgentStore
	if as, ok := memStore.(store.AgentStore); ok {
		agentStore = as
	}

	// Type-assert memStore to the org-enrollment token lookup. When the backing
	// store implements it (the node's *store.SQLiteStore does), the enroll
	// endpoint goes live automatically; otherwise it stays nil and the handler
	// reports 503. Tests inject a stub into this field directly.
	var orgEnrollTokens orgEnrollTokenStore
	if ts, ok := memStore.(orgEnrollTokenStore); ok {
		orgEnrollTokens = ts
	}
	var orgPolicyState orgPolicyStateStore
	if ps, ok := memStore.(orgPolicyStateStore); ok {
		orgPolicyState = ps
	}

	s := &Server{
		cometbftRPC:                   cometbftRPC,
		store:                         memStore,
		scoreStore:                    scoreStore,
		badgerStore:                   badgerStore,
		accessStore:                   accessStore,
		orgStore:                      orgStore,
		agentStore:                    agentStore,
		orgEnrollTokens:               orgEnrollTokens,
		orgPolicyState:                orgPolicyState,
		health:                        health,
		logger:                        logger,
		signingKey:                    signingKey,
		validatorSigningKeyConfigured: signingKeyConfigured,
		embedder:                      embedProvider,
		mempool:                       newMempoolSampler(cometbftRPC, DefaultMempoolMaxTxs),
		federationProbeSem:            make(chan struct{}, maxConcurrentFedAvailability),
		federationProbeBudget:         newFederationProbeRateBudget(),
		federationAvailability:        newFederationAvailabilityCache(),
	}
	s.router = s.setupRouter()
	return s
}

// SetSuppCache wires the supplementary data cache used for consensus-first writes.
// Must be called before the server starts accepting requests.
func (s *Server) SetSuppCache(cache SuppCacheWriter) {
	s.suppCache = cache
}

// stageSupplementary runs inside the signed submit callback, just before
// broadcast. Waiting for the signer can outlast the cache's default minute.
// Start retention here so FinalizeBlock can still consume the vector, triples,
// task assignee or co-commit content even on a slow commit.
func (s *Server) stageSupplementary(id string, data *memory.SupplementaryData) {
	if data == nil || s.suppCache == nil {
		return
	}
	if cache, ok := s.suppCache.(SuppCacheLifetimeWriter); ok {
		const maxDuration = time.Duration(1<<63 - 1)
		budget := min(broadcastTxCommitTimeout(), maxDuration-restWriteTimeoutHeadroom)
		cache.PutFor(id, data, max(time.Minute, budget+restWriteTimeoutHeadroom))
		return
	}
	s.suppCache.Put(id, data)
}

// SetMempoolCap wires the node's REAL runtime CometBFT mempool size
// (cometCfg.Mempool.Size in cmd/sage-gui/node.go) so mempool_pct in the
// backpressure signals is computed against the actual cap rather than the
// DefaultMempoolMaxTxs fallback. Call before the server starts accepting
// requests. Non-positive values are ignored.
func (s *Server) SetMempoolCap(n int) {
	s.mempool.setMaxTxs(n)
}

// SetPostV8ForkAccessor wires a dynamic predicate that reports whether the
// v8.0 access-control fork has activated. The function is invoked on each
// access check that fork-gates its semantics. Pass app.IsPostV8Fork from the
// owning SageApp at server-wire-up time. nil disables the gate (everything
// stays pre-fork — v7.1.1-equivalent).
func (s *Server) SetPostV8ForkAccessor(fn func() bool) {
	s.postV8ForkFn = fn
}

// isPostV8Fork is the internal accessor REST handlers use when calling
// HasAccessMultiOrg. Returns false (pre-fork) when no accessor is wired.
func (s *Server) isPostV8Fork() bool {
	if s.postV8ForkFn == nil {
		return false
	}
	return s.postV8ForkFn()
}

// SetPostV17ForNextTxAccessor wires the dynamic app-v17 transaction-envelope
// gate. Callers should pass app.IsAppV17ActiveForNextTx.
func (s *Server) SetPostV17ForNextTxAccessor(fn func() bool) {
	s.postV17ForNextTxFn = fn
}

func (s *Server) isPostV17ForNextTx() bool {
	return s.postV17ForNextTxFn != nil && s.postV17ForNextTxFn()
}

// SetPostV20ForNextTxAccessor wires the dynamic app-v20 scope-construction and
// validator/chain-bound governance gate. Callers should pass
// app.IsAppV20ActiveForNextTx.
func (s *Server) SetPostV20ForNextTxAccessor(fn func() bool) {
	s.postV20ForNextTxFn = fn
}

func (s *Server) isPostV20ForNextTx() bool {
	return s.postV20ForNextTxFn != nil && s.postV20ForNextTxFn()
}

// SetPostV22ForNextTxAccessor wires the dynamic app-v22 agent-capability gate.
// Callers should pass app.IsAppV22ActiveForNextTx.
func (s *Server) SetPostV22ForNextTxAccessor(fn func() bool) {
	s.postV22ForNextTxFn = fn
}

func (s *Server) isPostV22ForNextTx() bool {
	return s.postV22ForNextTxFn != nil && s.postV22ForNextTxFn()
}

// SetPostV23ForNextTxAccessor wires the dynamic app-v23 local enrollment,
// role, and Access Group gate. Callers should pass
// app.IsAppV23ActiveForNextTx.
func (s *Server) SetPostV23ForNextTxAccessor(fn func() bool) {
	s.postV23ForNextTxFn = fn
}

func (s *Server) isPostV23ForNextTx() bool {
	return s.postV23ForNextTxFn != nil && s.postV23ForNextTxFn()
}

// SetPostV27ForNextTxAccessor wires the dynamic app-v27 lifecycle and proof
// normalization gate. Callers should pass app.IsAppV27ActiveForNextTx.
func (s *Server) SetPostV27ForNextTxAccessor(fn func() bool) {
	s.postV27ForNextTxFn = fn
}

func (s *Server) isPostV27ForNextTx() bool {
	return s.postV27ForNextTxFn != nil && s.postV27ForNextTxFn()
}

// SetPostV30ForNextTxAccessor wires the dynamic authenticated-lineage gate.
// Callers should pass app.IsAppV30ActiveForNextTx.
func (s *Server) SetPostV30ForNextTxAccessor(fn func() bool) {
	s.postV30ForNextTxFn = fn
}

func (s *Server) isPostV30ForNextTx() bool {
	return s.postV30ForNextTxFn != nil && s.postV30ForNextTxFn()
}

// appV23IsRootIdentity keeps the sovereign node credential out of every
// ordinary-agent REST surface. Once app-v23 is active, inability to read the
// current Root fails closed so a transient store fault cannot leak it.
func (s *Server) appV23IsRootIdentity(agentID string) (bool, error) {
	if !s.isPostV23ForNextTx() {
		return false, nil
	}
	if s.badgerStore == nil {
		return false, fmt.Errorf("consensus Root state unavailable")
	}
	root, err := s.badgerStore.GetAppV23Root()
	if err != nil {
		return false, fmt.Errorf("read current CEREBRUM Root: %w", err)
	}
	if root == nil {
		return false, fmt.Errorf("current CEREBRUM Root is missing")
	}
	wasRoot, err := s.badgerStore.IsAppV23RootCredential(agentID)
	if err != nil {
		return false, fmt.Errorf("read CEREBRUM Root credential history: %w", err)
	}
	return wasRoot || agentID == root.PrincipalID || agentID == root.CredentialID, nil
}

// appV23ActiveOrdinaryAgent is the shared REST roster gate for agent-only
// surfaces. SQLite discoverability is not enrollment: after app-v23 an agent
// must have one active, internally consistent consensus enrollment and must
// not be any current or historical Root credential.
func (s *Server) appV23ActiveOrdinaryAgent(agentID string) (bool, error) {
	if !s.isPostV23ForNextTx() {
		return true, nil
	}
	if s.badgerStore == nil {
		return false, fmt.Errorf("consensus access-control state unavailable")
	}
	isRoot, err := s.appV23IsRootIdentity(agentID)
	if err != nil || isRoot {
		return false, err
	}
	enrollment, err := s.badgerStore.GetAppV23Enrollment(agentID)
	if err != nil {
		return false, fmt.Errorf("read local enrollment: %w", err)
	}
	role, err := s.badgerStore.GetAppV23Role(agentID)
	if err != nil {
		return false, fmt.Errorf("read local role: %w", err)
	}
	if enrollment == nil || role == nil || !enrollment.Active ||
		enrollment.AgentID != agentID || role.AgentID != agentID ||
		enrollment.Profile == store.AppV23ProfileRoot ||
		store.ValidateAppV23Policy(
			role.Role, enrollment.Profile, enrollment.Capabilities, enrollment.Clearance,
		) != nil {
		return false, nil
	}
	root, err := s.badgerStore.GetAppV23Root()
	if err != nil || root == nil {
		return false, fmt.Errorf("read current CEREBRUM Root")
	}
	if role.Role == store.AppV23RoleAdmin &&
		enrollment.RootGeneration != root.Generation {
		return false, nil
	}
	registered, err := s.badgerStore.GetRegisteredAgent(agentID)
	if err != nil {
		return false, fmt.Errorf("read registered agent: %w", err)
	}
	if registered == nil || registered.AgentID != agentID ||
		registered.Role != role.Role ||
		registered.Clearance != enrollment.Clearance ||
		registered.Capabilities != enrollment.Capabilities {
		return false, nil
	}
	return true, nil
}

// requireAppV23ActiveOrdinaryAgent is the shared HTTP boundary for surfaces
// where the caller acts as an agent rather than as the local human CEREBRUM
// operator. Root is permanently excluded; inactive, stale, and inconsistent
// enrollments fail closed. The outer app-v23 REST locality middleware remains
// responsible for keeping current Admin usable only from its own node.
func (s *Server) requireAppV23ActiveOrdinaryAgent(
	w http.ResponseWriter,
	agentID, surface string,
) bool {
	if !s.isPostV23ForNextTx() {
		return true
	}
	isRoot, err := s.appV23IsRootIdentity(agentID)
	if err != nil {
		writeProblem(w, http.StatusServiceUnavailable, "Access control unavailable",
			"Current CEREBRUM Root state is unavailable.")
		return false
	}
	if isRoot {
		writeProblemTyped(w, http.StatusForbidden,
			"https://sage.dev/errors/root-not-agent",
			"Root is not an agent",
			"CEREBRUM Root cannot use "+surface+".")
		return false
	}
	active, err := s.appV23ActiveOrdinaryAgent(agentID)
	if err != nil {
		writeProblem(w, http.StatusServiceUnavailable, "Access control unavailable",
			"Current local enrollment state is unavailable.")
		return false
	}
	if !active {
		writeProblemTyped(w, http.StatusForbidden,
			"https://sage.dev/errors/active-agent-required",
			"Active agent required",
			surface+" is available only to an active ordinary agent on this SAGE.")
		return false
	}
	return true
}

func (s *Server) rejectAppV23RootAgentTarget(w http.ResponseWriter, agentID string) bool {
	isRoot, err := s.appV23IsRootIdentity(agentID)
	if err != nil {
		writeProblem(w, http.StatusServiceUnavailable, "Access control unavailable",
			"Current CEREBRUM Root state is unavailable.")
		return true
	}
	if isRoot {
		writeProblem(w, http.StatusForbidden, "Root is not an agent",
			"CEREBRUM Root cannot be used as an organization or department member.")
		return true
	}
	return false
}

// SetAppV23RootKeyResolver wires the local CEREBRUM countersignature broker.
// The resolver must return a key only when it exactly produces the requested
// committed credential ID. Generic REST callers never receive the key.
func (s *Server) SetAppV23RootKeyResolver(
	resolver func(string) (ed25519.PrivateKey, bool),
) {
	s.appV23RootKeyResolver = resolver
}

// signTx adds the local app-v23 elevation proof required by every promoted
// Admin action, then signs the outer consensus envelope with the validator key.
// Root and non-Admin principals retain their normal envelopes. Consensus is
// still authoritative; this broker is only the usable local proof producer.
func (s *Server) signTx(parsed *tx.ParsedTx) error {
	if len(s.signingKey) != ed25519.PrivateKeySize {
		return fmt.Errorf("validator signing key is unavailable")
	}
	if err := s.embedAppV23LocalElevation(parsed); err != nil {
		return err
	}
	return tx.SignTx(parsed, s.signingKey)
}

func (s *Server) embedAppV23LocalElevation(parsed *tx.ParsedTx) error {
	if !s.isPostV23ForNextTx() {
		return nil
	}
	if parsed == nil {
		return fmt.Errorf("app-v23 elevation: missing transaction")
	}
	if parsed.LocalElevation != nil {
		return fmt.Errorf("app-v23 elevation: caller-supplied elevation is forbidden")
	}
	if len(parsed.AgentPubKey) != ed25519.PublicKeySize {
		return nil
	}
	actorID := hex.EncodeToString(parsed.AgentPubKey)
	if s.badgerStore == nil {
		return fmt.Errorf("app-v23 elevation: consensus state is unavailable")
	}
	root, err := s.badgerStore.GetAppV23Root()
	if err != nil || root == nil {
		return fmt.Errorf("app-v23 elevation: current CEREBRUM Root is unavailable")
	}
	if actorID == root.CredentialID {
		return nil
	}
	enrollment, err := s.badgerStore.GetAppV23Enrollment(actorID)
	if err != nil {
		return fmt.Errorf("app-v23 elevation: read Admin enrollment: %w", err)
	}
	role, err := s.badgerStore.GetAppV23Role(actorID)
	if err != nil {
		return fmt.Errorf("app-v23 elevation: read Admin role: %w", err)
	}
	if enrollment == nil || role == nil || !enrollment.Active ||
		role.Role != store.AppV23RoleAdmin {
		return nil
	}
	if enrollment.RootGeneration != root.Generation ||
		store.ValidateAppV23Policy(
			role.Role, enrollment.Profile, enrollment.Capabilities, enrollment.Clearance,
		) != nil {
		return fmt.Errorf("app-v23 elevation: Admin enrollment is stale or invalid")
	}
	if s.appV23RootKeyResolver == nil {
		return fmt.Errorf("app-v23 elevation: local CEREBRUM broker is unavailable")
	}
	rootKey, ok := s.appV23RootKeyResolver(root.CredentialID)
	if !ok || len(rootKey) != ed25519.PrivateKeySize {
		return fmt.Errorf("app-v23 elevation: current Root credential is unavailable")
	}
	rootPublic, ok := rootKey.Public().(ed25519.PublicKey)
	if !ok || hex.EncodeToString(rootPublic) != root.CredentialID {
		return fmt.Errorf("app-v23 elevation: resolved Root credential does not match consensus")
	}
	heightBytes, err := s.badgerStore.GetState("height")
	if err != nil || len(heightBytes) != 8 {
		return fmt.Errorf("app-v23 elevation: committed consensus height is unavailable")
	}
	committedHeight := int64(binary.BigEndian.Uint64(heightBytes)) // #nosec G115 -- consensus heights are bounded positive int64.
	if committedHeight < 0 {
		return fmt.Errorf("app-v23 elevation: committed consensus height is invalid")
	}
	nextHeight := committedHeight + 1
	nonceBytes := make([]byte, 16)
	if _, nonceErr := rand.Read(nonceBytes); nonceErr != nil {
		return fmt.Errorf("app-v23 elevation: generate nonce: %w", nonceErr)
	}
	proof := &tx.LocalElevationProof{
		RootGeneration:   root.Generation,
		ValidFromHeight:  nextHeight,
		ValidUntilHeight: nextHeight + store.AppV23MaxElevationWindow,
		Nonce:            hex.EncodeToString(nonceBytes),
	}
	actionBytes, err := tx.PayloadBytes(parsed)
	if err != nil {
		return fmt.Errorf("app-v23 elevation: encode action: %w", err)
	}
	proof.Signature = ed25519.Sign(
		rootKey,
		tx.AppV23ElevationSignBytes(root.Scope, actorID, parsed.Type, actionBytes, proof),
	)
	parsed.LocalElevation = proof
	return nil
}

// loadValidatorSigningKey loads the CometBFT validator private key so that
// vote transactions are signed by the same identity in the validator set.
// This is critical for quorum: checkAndApplyQuorum matches votes by validator ID.
func loadValidatorSigningKey(logger zerolog.Logger) (ed25519.PrivateKey, bool) {
	keyFile := os.Getenv("VALIDATOR_KEY_FILE")
	if keyFile == "" {
		logger.Warn().Msg("VALIDATOR_KEY_FILE not set — generating compatibility signing key (governance disabled)")
		_, sk, _ := ed25519.GenerateKey(nil)
		return sk, false
	}

	data, err := os.ReadFile(keyFile) //nolint:gosec // keyFile is from trusted config
	if err != nil {
		logger.Error().Err(err).Str("file", keyFile).Msg("failed to read validator key file — using compatibility key (governance disabled)")
		_, sk, _ := ed25519.GenerateKey(nil)
		return sk, false
	}

	// CometBFT priv_validator_key.json format:
	// { "priv_key": { "type": "tendermint/PrivKeyEd25519", "value": "<base64 of 64-byte ed25519 key>" } }
	var keyDoc struct {
		PrivKey struct {
			Type  string `json:"type"`
			Value string `json:"value"`
		} `json:"priv_key"`
	}
	if err = json.Unmarshal(data, &keyDoc); err != nil {
		logger.Error().Err(err).Msg("failed to parse validator key JSON — using compatibility key (governance disabled)")
		_, sk, _ := ed25519.GenerateKey(nil)
		return sk, false
	}

	keyBytes, err := base64.StdEncoding.DecodeString(keyDoc.PrivKey.Value)
	if err != nil || len(keyBytes) != ed25519.PrivateKeySize {
		logger.Error().Err(err).Int("key_len", len(keyBytes)).Msg("invalid validator key — using compatibility key (governance disabled)")
		_, sk, _ := ed25519.GenerateKey(nil)
		return sk, false
	}

	sk := ed25519.PrivateKey(keyBytes)
	pub, _ := sk.Public().(ed25519.PublicKey)
	pubHex := fmt.Sprintf("%x", pub)
	logger.Info().Str("validator_id", pubHex[:16]+"...").Msg("loaded CometBFT validator signing key")
	return sk, true
}

// SetValidatorSigningKey injects the concrete private-validator key owned by
// the embedding runtime. Governance never trusts the random compatibility key
// created by NewServer, so sage-gui/amid must call this before serving.
func (s *Server) SetValidatorSigningKey(key ed25519.PrivateKey) error {
	if len(key) != ed25519.PrivateKeySize {
		return fmt.Errorf("validator signing key has length %d, want %d", len(key), ed25519.PrivateKeySize)
	}
	s.signingKey = append(ed25519.PrivateKey(nil), key...)
	s.validatorSigningKeyConfigured = true
	return nil
}

// DisableValidatorSigningKey removes this server's validator signing key. The
// embedding runtimes call this before attempting authoritative key injection,
// preventing NewServer's legacy VALIDATOR_KEY_FILE fallback from remaining
// enabled when an explicit --home/--validator-key-file load fails.
func (s *Server) DisableValidatorSigningKey() {
	s.validatorSigningKeyConfigured = false
	s.signingKey = nil
}

// SetFederation wires the v11 federation transport. Must be called before the
// server starts accepting requests (same contract as SetSuppCache). nil keeps
// every federation surface disabled.
func (s *Server) SetFederation(f FederationService) {
	s.federation = f
	if source, ok := f.(interface{ SetMessageWakeNotifier(func(string, uint64)) }); ok {
		source.SetMessageWakeNotifier(s.publishMessageWake)
	}
	// RFC #443 fleet manual QR JOIN gate, backed by the node-local org policy
	// store (a node with no enrollment keeps JOIN unchanged).
	if gated, ok := f.(interface{ SetJoinPeerGate(federation.JoinPeerGate) }); ok {
		gated.SetJoinPeerGate(s.fleetJoinGate)
	}
	// RFC #443 Phase B: introduced agreements are usable only while their
	// newest introduced_link row is active, and their sharing stays inside the
	// org's owner envelope. Manual agreements have no row and are unchanged.
	if hooked, ok := f.(interface {
		SetIntroducedLinkSource(federation.IntroducedLinkSource)
		SetIntroducedSharingCap(federation.IntroducedSharingCap)
	}); ok {
		hooked.SetIntroducedLinkSource(introducedLinkSourceAdapter{s: s})
		hooked.SetIntroducedSharingCap(s.introducedSharingCap)
	}
	// RFC #443 Phase B2b: the intro handshake reads offers, cards and owner
	// acceptances from the node-local org policy store.
	if wired, ok := f.(interface {
		SetIntroOrgSource(federation.IntroOrgSource)
	}); ok {
		wired.SetIntroOrgSource(introOrgSourceAdapter{s: s})
	}
}

// SetNodeOperatorID records the hex-encoded ed25519 public key that
// identifies the local node operator (~/.sage/agent.key). Requests signed
// with this key bypass agent-isolation RBAC on read paths since the
// operator owns the node and shouldn't be subject to cross-agent visibility
// filtering. Domain access and classification gates still apply.
//
// Empty string disables the bypass (default — pre-v7.1 behaviour).
func (s *Server) SetNodeOperatorID(id string) {
	s.nodeOperatorID = id
}

// NodeOperatorID returns the configured operator ID for diagnostic use.
func (s *Server) NodeOperatorID() string {
	return s.nodeOperatorID
}

// SetGovernanceOperatorID configures the sole HTTP signer allowed to ask this
// validator to propose, vote, or cancel. The canonical lowercase encoding
// avoids rejecting valid uppercase hex identities after middleware verification.
func (s *Server) SetGovernanceOperatorID(id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		s.governanceOperatorID = ""
		return nil
	}
	pub, err := auth.AgentIDToPublicKey(id)
	if err != nil {
		return fmt.Errorf("governance operator id: %w", err)
	}
	s.governanceOperatorID = auth.PublicKeyToAgentID(pub)
	return nil
}

// GovernanceOperatorID returns the canonical configured governance operator.
func (s *Server) GovernanceOperatorID() string {
	return s.governanceOperatorID
}

// SetGovernanceDomainAccessor wires the committed app-v20 chain domain used to
// bind delegated operator proofs to this chain. nil/empty fails closed once
// app-v20 is active.
func (s *Server) SetGovernanceDomainAccessor(fn func() string) {
	s.governanceDomainFn = fn
}

// setupRouter configures the chi router with middleware and routes.
func (s *Server) setupRouter() chi.Router {
	r := chi.NewRouter()

	// Global middleware
	r.Use(messageStorageNoStore)
	r.Use(workflowJournalNoStore)
	r.Use(privateMediaNoStore)
	r.Use(middleware.RequestLogger)
	r.Use(middleware.RateLimitMiddleware())
	corsOrigins := []string{"*"}
	if origins := os.Getenv("CORS_ALLOWED_ORIGINS"); origins != "" {
		corsOrigins = strings.Split(origins, ",")
	}
	r.Use(cors.Handler(cors.Options{
		AllowedOrigins:   corsOrigins,
		AllowedMethods:   []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
		AllowedHeaders:   []string{"Accept", "Content-Type", "X-Agent-ID", "X-Signature", "X-Timestamp", "X-Nonce"},
		ExposedHeaders:   []string{"X-Request-ID", "X-Sage-Mempool-Pct", "Retry-After"},
		AllowCredentials: false,
		MaxAge:           300,
	}))

	// Public endpoints (no auth)
	r.Get("/health", s.health.HealthHandler)
	r.Get("/ready", s.health.ReadinessHandler)

	// Authenticated API routes
	r.Group(func(r chi.Router) {
		r.Use(middleware.Ed25519AuthMiddleware)
		r.Use(s.appV23LocalAdminBoundary)
		// Recipient discovery is part of the agent pipeline surface. Before
		// app-v23 the boundary is a no-op; after activation it excludes Root,
		// pending, inactive, and internally inconsistent principals just like
		// resolve/send/inbox do.
		r.With(s.appV23PipelineAgentBoundary).Get("/v1/agents", s.handleListRegisteredAgents)
		r.With(s.appV23PipelineAgentBoundary).Get("/v1/agents/directory", s.handleListAgentDirectory)
		r.With(s.appV23PipelineAgentBoundary).Get("/v1/agents/lookup", s.handleFindRegisteredAgents)

		// Cluster-node signer-fence recovery. The detailed state and proof-based
		// lift are operator-only; public health and Prometheus retain the coarse
		// active-count and oldest-age alarm. The proof is always read locally.
		r.With(s.requireSignerFenceOperator).
			Get("/v1/dashboard/signer-fence/status", s.handleSignerFenceStatus)
		r.With(s.requireSignerFenceOperator).
			Post("/v1/dashboard/signer-fence/lift", s.handleSignerFenceLift)
		r.With(s.requireSignerFenceOperator).
			Post("/v1/dashboard/signer-fence/abandon", s.handleSignerFenceAbandon)

		// Memory endpoints
		r.Post("/v1/memory/submit", s.handleSubmitMemory)
		r.Post("/v1/memory/evidence", s.handleUploadEvidence)
		r.Post("/v1/memory/message-citation", s.handleMessageCitation)
		r.Post("/v1/memory/query", s.handleQueryMemory)
		r.Post("/v1/memory/search", s.handleSearchMemory)
		r.Post("/v1/memory/hybrid", s.handleHybridSearchMemory)
		r.Get("/v1/memory/{memory_id}", s.handleGetMemory)
		r.Post("/v1/memory/{memory_id}/vote", s.handleVoteMemory)
		r.Post("/v1/memory/{memory_id}/challenge", s.handleChallengeMemory)
		r.Post("/v1/memory/{memory_id}/forget", s.handleForgetMemory)
		r.Post("/v1/memory/{memory_id}/reinstate", s.handleReinstateMemory)
		r.Post("/v1/memory/{memory_id}/corroborate", s.handleCorroborateMemory)
		r.Post("/v1/memory/{memory_id}/outcome", s.handleMemoryOutcome)
		r.Put("/v1/memory/{memory_id}/task-status", s.handleUpdateTaskStatus)
		r.Post("/v1/memory/link", s.handleLinkMemories)
		r.Post("/v1/memory/links", s.handleGetLinksAmong)
		r.Get("/v1/memory/tasks", s.handleGetOpenTasks)
		r.Get("/v1/memory/list", s.handleListMemoriesAuth)
		r.Get("/v1/memory/timeline", s.handleTimelineAuth)
		r.Post("/v1/memory/pre-validate", s.handlePreValidate)

		// v11 federation transport (all OFF-consensus; consensus effects go
		// through ordinary signed txs broadcast to CometBFT)
		r.Post("/v1/federation/cross", s.handleCrossFedSet)
		r.Get("/v1/federation/cross", s.handleCrossFedList)
		r.Post("/v1/federation/cross/{chain_id}/revoke", s.handleCrossFedRevoke)
		r.Get("/v1/federation/cross/{chain_id}/status", s.handleCrossFedPeerStatus)
		// Caller-filtered, read-only federation discovery for ordinary agents.
		// All trust/policy/copy mutations stay on operator-only routes below.
		r.Get("/v1/federation/available", s.handleFederationAvailable)
		r.Post("/v1/federation/recall-plan", s.handleFederationRecallPlan)
		r.Post("/v1/federation/guests/prepare", s.handleFederatedGuestPrepare)
		r.Post("/v1/federation/guests/elevation", s.handleFederatedGuestElevation)
		r.Post("/v1/federation/guests/commit", s.handleFederatedGuestCommit)
		r.Get("/v1/federation/guests", s.handleFederatedGuestList)
		r.Post("/v1/federation/contacts/authorize", s.handleFederatedContactAuthorize)
		r.Post("/v1/federation/cross/{chain_id}/write", s.handleCrossFedWrite)
		// v11.6 host-controlled domain sync (off-consensus; local federation control)
		r.Put("/v1/federation/cross/{chain_id}/sync", s.handleSyncDomainsSet)
		r.Get("/v1/federation/cross/{chain_id}/sync", s.handleSyncDomainsGet)
		r.Get("/v1/federation/cross/{chain_id}/sync/status", s.handleSyncStatus)

		// v11 real-TOTP JOIN ceremony - the localhost control surface used by
		// the guided guest/host wizards. Post-v23 follows current Root/Admin.
		r.Post("/v1/federation/join/host/create", s.handleJoinHostCreate)
		r.Post("/v1/federation/join/host/scan-return", s.handleJoinHostScanReturn)
		r.Get("/v1/federation/join/host/{session_id}", s.handleJoinHostStatus)
		r.Post("/v1/federation/join/host/{session_id}/approve", s.handleJoinHostApprove)
		r.Post("/v1/federation/join/host/{session_id}/abort", s.handleJoinHostAbort)
		r.Post("/v1/federation/join/guest/scan", s.handleJoinGuestScan)
		r.Post("/v1/federation/join/guest/request", s.handleJoinGuestRequest)
		r.Post("/v1/federation/join/guest/confirm", s.handleJoinGuestConfirm)
		r.Post("/v1/cocommit/submit", s.handleCoCommitSubmit)
		r.Post("/v1/cocommit/{shared_id}/receipt/send", s.handleCoCommitReceiptSend)
		r.Get("/v1/cocommit/{shared_id}/status", s.handleCoCommitStatus)

		// Agent endpoints
		r.Get("/v1/agent/me", s.handleGetAgent)
		r.Get("/v1/agent/me/domains", s.handleGetAgentReadableDomains)
		r.Get("/v1/agent/me/domains/owned", s.handleGetAgentOwnedDomainsPage)

		// On-chain agent identity endpoints
		r.Post("/v1/agent/register", s.handleAgentRegister)
		r.Put("/v1/agent/update", s.handleAgentUpdate)
		r.Get("/v1/agent/{id}", s.handleGetRegisteredAgent)
		r.Put("/v1/agent/{id}/permission", s.handleAgentSetPermission)

		// Validator endpoints
		r.Get("/v1/validator/pending", s.handleGetPending)
		r.Get("/v1/validator/epoch", s.handleGetEpoch)

		// Chain backpressure signal — TTL-cached mempool depth vs the runtime
		// cap so writers can self-throttle without polling raw CometBFT RPC.
		r.Get("/v1/chain/backpressure", s.handleChainBackpressure)

		// Embedding endpoints (local Ollama, no cloud). /personal is the
		// historical sage-gui alias; keep it on the exact same authenticated,
		// enrolled implementation so a non-loopback bind never exposes a
		// second unauthenticated embedding service.
		r.With(s.appV23EmbedBoundary).Post("/v1/embed", s.handleEmbed)
		r.With(s.appV23EmbedBoundary).Post("/v1/embed/personal", s.handleEmbed)
		r.With(s.appV23EmbedBoundary).Get("/v1/embed/info", s.handleEmbedInfo)

		// Access control endpoints
		r.Post("/v1/access/request", s.handleAccessRequest)
		r.Post("/v1/access/grant", s.handleAccessGrant)
		r.Post("/v1/access/revoke", s.handleAccessRevoke)
		r.Get("/v1/access/grants/{agent_id}", s.handleListGrants)
		r.Get("/v1/access/grants-snapshot/{agent_id}", s.handleDirectGrantsSnapshot)
		r.Post("/v1/domain/register", s.handleDomainRegister)
		r.Post("/v1/domain/reassign", s.handleDomainReassign)
		r.Get("/v1/domain/{name}", s.handleGetDomain)

		// Organization endpoints
		r.Post("/v1/org/register", s.handleOrgRegister)
		r.Get("/v1/org/by-name/{name}", s.handleGetOrgByName)
		r.Get("/v1/org/{org_id}", s.handleGetOrg)
		r.Get("/v1/org/{org_id}/members", s.handleListOrgMembers)
		r.Post("/v1/org/{org_id}/member", s.handleOrgAddMember)
		r.Post("/v1/org/{org_id}/enroll", s.handleOrgEnroll)
		r.Post("/v1/org/{org_id}/enroll-tokens", s.handleOrgEnrollTokenIssue)
		r.Get("/v1/org/{org_id}/enroll-tokens", s.handleOrgEnrollTokenList)
		r.Delete("/v1/org/{org_id}/enroll-tokens/{id}", s.handleOrgEnrollTokenRevoke)
		r.Post("/v1/org/{org_id}/policy", s.handleOrgPolicyUpdate)
		r.Get("/v1/org/{org_id}/policy", s.handleOrgPolicyStatus)
		r.Post("/v1/org/{org_id}/policy/equivocation/ack", s.handleOrgEquivocationAck)
		r.Post("/v1/org/{org_id}/roster", s.handleOrgRosterUpdate)
		r.Get("/v1/org/{org_id}/roster", s.handleOrgRosterStatus)
		r.Post("/v1/org/{org_id}/card", s.handleOrgCardMint)
		r.Get("/v1/org/{org_id}/card", s.handleOrgCardStatus)
		r.Post("/v1/federation/join-overrides", s.handleJoinOverrideApply)
		r.Get("/v1/federation/join-overrides", s.handleJoinOverrideList)
		// RFC #443 Phase B1: owner envelope, intro offers, introduced links.
		r.Post("/v1/org/{org_id}/envelope", s.handleOrgEnvelopeApply)
		r.Get("/v1/org/{org_id}/envelope", s.handleOrgEnvelopeStatus)
		r.Get("/v1/org/{org_id}/offers", s.handleOrgOffers)
		r.Post("/v1/org/{org_id}/offers/{offer_id}/reoffer", s.handleOrgReoffer)
		// RFC #443 Phase B2b: owner accept of an intro offer.
		r.Post("/v1/org/{org_id}/offers/{offer_id}/accept", s.handleOrgOfferAccept)
		r.Get("/v1/federation/introduced-links", s.handleIntroducedLinkList)
		r.Delete("/v1/org/{org_id}/member/{agent_id}", s.handleOrgRemoveMember)
		r.Post("/v1/org/{org_id}/clearance", s.handleOrgSetClearance)

		// Federation endpoints
		r.Post("/v1/federation/propose", s.handleFederationPropose)
		r.Post("/v1/federation/{fed_id}/approve", s.handleFederationApprove)
		r.Post("/v1/federation/{fed_id}/revoke", s.handleFederationRevoke)
		r.Get("/v1/federation/{fed_id}", s.handleGetFederation)
		r.Get("/v1/federation/active/{org_id}", s.handleListFederations)

		// Department endpoints
		r.Post("/v1/org/{org_id}/dept", s.handleDeptRegister)
		r.Get("/v1/org/{org_id}/dept/{dept_id}", s.handleGetDept)
		r.Get("/v1/org/{org_id}/depts", s.handleListOrgDepts)
		r.Post("/v1/org/{org_id}/dept/{dept_id}/member", s.handleDeptAddMember)
		r.Delete("/v1/org/{org_id}/dept/{dept_id}/member/{agent_id}", s.handleDeptRemoveMember)
		r.Get("/v1/org/{org_id}/dept/{dept_id}/members", s.handleListDeptMembers)

		// Pipeline endpoints are agent-to-agent only. CEREBRUM Root is a
		// sovereign authority credential, never an inbox/contact identity.
		r.Group(func(r chi.Router) {
			r.Use(s.appV23PipelineAgentBoundary)
			r.Post("/v1/messages", s.handleMessageSend)
			r.Get("/v1/messages/storage", s.handleMessageStorageStatus)
			r.Get("/v1/workflows", s.handleListWorkflowJournal)
			r.Get("/v1/workflows/{uuid}", s.handleGetWorkflowJournal)
			r.Put("/v1/workflows/{uuid}", s.handlePutWorkflowJournal)
			r.Get("/v1/private-media/{uuid}", s.handleGetPrivateMedia)
			r.Put("/v1/private-media/{uuid}", s.handlePutPrivateMedia)
			r.Get("/v1/messages/wake", s.handleMessageWake)
			r.Get("/v1/messages/wake-state", s.handleMessageWakeState)
			r.Get("/v1/inbox/activity-state", s.handleInboxActivityState)
			r.Get("/v1/messages/claimed-elsewhere", s.handleMessagesClaimedElsewhere)
			r.Get("/v1/messages/own-claimed-unfinished", s.handleOwnClaimedUnfinishedMessages)
			r.Get("/v1/messages/inbox", s.handleMessageInbox)
			r.Get("/v1/messages/{message_id}/inspect", s.handleMessageInspect)
			r.Put("/v1/messages/{message_id}/claim", s.handleMessageClaim)
			r.Post("/v1/messages/receive", s.handleMessagesReceive)
			r.Post("/v1/messages/{message_id}/reply", s.handleMessageReply)
			r.Post("/v1/messages/{message_id}/close", s.handleMessageClose)
			r.Put("/v1/messages/{message_id}/handoff", s.handleMessageHandoff)
			r.Put("/v1/messages/{message_id}/claim-session", s.handleFederatedMessageClaimSession)
			r.Put("/v1/messages/{message_id}/read", s.handleMessageRead)
			r.Put("/v1/messages/read-batch", s.handleMessageReadBatch)
			r.Get("/v1/messages/{message_id}/status", s.handleMessageStatus)
			r.Get("/v1/messages/replies/{reply_event_id}/status", s.handleMessageReplyStatus)
			r.Post("/v1/pipe/resolve", s.handlePipeResolve)
			r.Post("/v1/pipe/send", s.handlePipeSend)
			r.Get("/v1/pipe/inbox", s.handlePipeInbox)
			r.Get("/v1/pipe/history/inbox", s.handlePipeInboxHistory)
			r.Get("/v1/pipe/history/outbox", s.handlePipeOutbox)
			r.Get("/v1/pipe/updates", s.handlePipeUpdates)
			r.Put("/v1/pipe/{pipe_id}/claim", s.handlePipeClaim)
			r.Get("/v1/pipe/{pipe_id}/receipt/challenge/{kind}", s.handlePipeReceiptChallenge)
			r.Put("/v1/pipe/{pipe_id}/receipt/{kind}", s.handlePipeReceiptRecord)
			r.Post("/v1/pipe/receipts/challenge-batch", s.handlePipeReceiptChallengeBatch)
			r.Put("/v1/pipe/receipts/batch", s.handlePipeReceiptRecordBatch)
			r.Get("/v1/pipe/{pipe_id}/receipt", s.handlePipeReceiptStatus)
			r.Put("/v1/pipe/{pipe_id}/result", s.handlePipeResult)
			r.Put("/v1/pipe/{message_id}/read", s.handleMessageRead)
			r.Get("/v1/pipe/{pipe_id}", s.handlePipeStatus)
			r.Get("/v1/pipe/results", s.handlePipeResults)
		})

		// Governance endpoints
		r.Get("/v1/governance/context", s.handleGovernanceContext)
		r.Post("/v1/governance/propose", s.handleGovPropose)
		r.Post("/v1/governance/vote", s.handleGovVote)
		r.Post("/v1/governance/cancel", s.handleGovCancel)

		// v11.9 canonical scope topology (operator/admin read-only).
		r.Get("/v1/scopes", s.handleListScopes)
		r.Get("/v1/scopes/{scope_id}", s.handleGetScope)

		// HTTP MCP token management — admin issues tokens for external MCP
		// clients (ChatGPT, Cursor, etc.) that can't sign every request with
		// ed25519. The tokens themselves are validated by the bearer-auth
		// middleware on /v1/mcp/sse + /v1/mcp/streamable, NOT here.
		r.Post("/v1/mcp/tokens", s.handleMCPTokenIssue)
		r.Get("/v1/mcp/tokens", s.handleMCPTokenList)
		r.Delete("/v1/mcp/tokens/{id}", s.handleMCPTokenRevoke)
	})

	return r
}

// appV23LocalAdminBoundary enforces the one host fact consensus cannot prove:
// Root and promoted Admin authority are usable only from the machine running
// this SAGE node. Every authenticated REST read and mutation passes this
// middleware; ordinary Members/Managers retain their existing network posture.
//
// Both the socket peer and Host must be loopback. Forwarding headers are
// deny-only corroboration: they can prove that a loopback reverse-proxy socket
// carried a remote request, but can never turn a non-loopback request local.
func (s *Server) appV23LocalAdminBoundary(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.isPostV23ForNextTx() {
			next.ServeHTTP(w, r)
			return
		}
		if s.badgerStore == nil {
			writeProblem(w, http.StatusServiceUnavailable, "Access control unavailable",
				"Consensus access-control state is unavailable.")
			return
		}
		actorID := middleware.ContextAgentID(r.Context())
		root, err := s.badgerStore.GetAppV23Root()
		if err != nil || root == nil {
			writeProblem(w, http.StatusServiceUnavailable, "Access control unavailable",
				"Current CEREBRUM Root state is unavailable.")
			return
		}
		if actorID == root.CredentialID {
			if !isAppV23LoopbackControlRequest(r) {
				writeProblem(w, http.StatusForbidden, "Local Root required",
					"CEREBRUM Root requests are accepted only through localhost on this machine.")
				return
			}
			next.ServeHTTP(w, r)
			return
		}
		if actorID == root.PrincipalID && root.CredentialID != root.PrincipalID {
			writeProblem(w, http.StatusForbidden, "Current Root required",
				"The authenticated credential is no longer the current CEREBRUM Root.")
			return
		}
		enrollment, err := s.badgerStore.GetAppV23Enrollment(actorID)
		if err != nil {
			writeProblem(w, http.StatusServiceUnavailable, "Access control unavailable",
				"Local enrollment state is unavailable.")
			return
		}
		role, err := s.badgerStore.GetAppV23Role(actorID)
		if err != nil {
			writeProblem(w, http.StatusServiceUnavailable, "Access control unavailable",
				"Local role state is unavailable.")
			return
		}
		if enrollment == nil || role == nil || !enrollment.Active ||
			role.Role != store.AppV23RoleAdmin {
			next.ServeHTTP(w, r)
			return
		}
		if enrollment.RootGeneration != root.Generation ||
			store.ValidateAppV23Policy(
				role.Role, enrollment.Profile, enrollment.Capabilities, enrollment.Clearance,
			) != nil {
			writeProblem(w, http.StatusForbidden, "Current local Admin required",
				"The authenticated Admin approval belongs to an obsolete Root generation.")
			return
		}
		if !isAppV23LoopbackControlRequest(r) {
			writeProblem(w, http.StatusForbidden, "Local Admin required",
				"Promoted Admin requests are accepted only through localhost on this machine.")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func isAppV23LoopbackControlRequest(r *http.Request) bool {
	if r == nil || !appV23SocketAddressIsLoopback(r.RemoteAddr) ||
		!appV23HostIsLoopback(r.Host) {
		return false
	}
	if !appV23ForwardedIPListIsLoopback(r.Header.Values("X-Forwarded-For")) ||
		!appV23ForwardedIPListIsLoopback(r.Header.Values("X-Real-IP")) ||
		!appV23ForwardedHostListIsLoopback(r.Header.Values("X-Forwarded-Host")) ||
		!appV23RFCForwardedIsLoopback(r.Header.Values("Forwarded")) {
		return false
	}
	return true
}

func appV23SocketAddressIsLoopback(address string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(address))
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func appV23HostIsLoopback(raw string) bool {
	host := strings.TrimSpace(raw)
	if host == "" {
		return false
	}
	if parsed, _, err := net.SplitHostPort(host); err == nil {
		host = parsed
	}
	host = strings.TrimPrefix(strings.TrimSuffix(host, "]"), "[")
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func appV23ForwardedIPListIsLoopback(values []string) bool {
	for _, value := range values {
		for _, entry := range strings.Split(value, ",") {
			entry = strings.Trim(strings.TrimSpace(entry), `"`)
			if entry == "" || !appV23ForwardedAddressIsLoopback(entry) {
				return false
			}
		}
	}
	return true
}

func appV23ForwardedHostListIsLoopback(values []string) bool {
	for _, value := range values {
		for _, entry := range strings.Split(value, ",") {
			if !appV23HostIsLoopback(strings.Trim(strings.TrimSpace(entry), `"`)) {
				return false
			}
		}
	}
	return true
}

func appV23ForwardedAddressIsLoopback(raw string) bool {
	value := strings.Trim(strings.TrimSpace(raw), `"`)
	if value == "" || strings.EqualFold(value, "unknown") || strings.HasPrefix(value, "_") {
		return false
	}
	if host, _, err := net.SplitHostPort(value); err == nil {
		value = host
	}
	value = strings.TrimPrefix(strings.TrimSuffix(value, "]"), "[")
	if strings.EqualFold(value, "localhost") {
		return true
	}
	ip := net.ParseIP(value)
	return ip != nil && ip.IsLoopback()
}

func appV23RFCForwardedIsLoopback(values []string) bool {
	for _, value := range values {
		for _, element := range strings.Split(value, ",") {
			for _, parameter := range strings.Split(element, ";") {
				name, raw, found := strings.Cut(strings.TrimSpace(parameter), "=")
				if !found {
					return false
				}
				switch strings.ToLower(strings.TrimSpace(name)) {
				case "for":
					if !appV23ForwardedAddressIsLoopback(raw) {
						return false
					}
				case "host":
					if !appV23HostIsLoopback(strings.Trim(strings.TrimSpace(raw), `"`)) {
						return false
					}
				}
			}
		}
	}
	return true
}

func (s *Server) appV23PipelineAgentBoundary(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		agentID := middleware.ContextAgentID(r.Context())
		if !s.requireAppV23ActiveOrdinaryAgent(w, agentID, "agent pipeline work") {
			return
		}
		next.ServeHTTP(w, r)
	})
}

// embedAgentAuth copies the authenticated agent's cryptographic proof from the
// request context into the ParsedTx. This allows ABCI to independently verify
// the agent's identity on-chain — no trust in REST payload fields needed.
func (s *Server) embedAgentAuth(ctx context.Context, ptx *tx.ParsedTx) {
	proof := middleware.ContextAgentAuth(ctx)
	if proof == nil {
		return
	}
	ptx.AgentPubKey = proof.PubKey
	ptx.AgentSig = proof.Signature
	ptx.AgentTimestamp = proof.Timestamp
	ptx.AgentBodyHash = proof.BodyHash
	ptx.AgentNonce = proof.Nonce
	// Appending this field before activation would make a new binary produce
	// bytes an old binary cannot reproduce when it verifies the outer node
	// signature. Keep it absent until the activation block has committed.
	if s.isPostV17ForNextTx() {
		ptx.AgentRequest = append([]byte(nil), proof.CanonicalRequest...)
	}
}

// Router returns the underlying chi router for testing.
func (s *Server) Router() chi.Router {
	return s.router
}

// Start begins listening on the given address.
func (s *Server) Start(addr string) error {
	s.httpServer = s.newHTTPServer(addr, nil)
	s.logger.Info().Str("addr", addr).Msg("starting REST API server")
	return s.httpServer.ListenAndServe()
}

// StartTLS begins listening with TLS on the given address.
// Certificates are loaded from the provided tls.Config (not from file paths).
func (s *Server) StartTLS(addr string, tlsConfig *tls.Config) error {
	s.httpServer = s.newHTTPServer(addr, tlsConfig)
	s.logger.Info().Str("addr", addr).Msg("starting REST API server (TLS)")
	return s.httpServer.ListenAndServeTLS("", "") // Certs from TLSConfig.
}

const (
	restReadTimeout          = 15 * time.Second
	restWriteTimeoutHeadroom = 30 * time.Second
	maxRESTWriteTimeout      = 10 * time.Minute
)

// restWriteTimeout covers the sequential submit lifecycle: embedding (including
// retries), nonce-lease acquisition, consensus confirmation, then bounded
// projection/tag bookkeeping and response delivery. A write deadline does not
// cancel the detached authorized transaction: expiring it early discards a valid
// acknowledgment and leaves the caller unable to distinguish success from
// failure. Keep the existing resource cap, checking each addition for overflow.
func restWriteTimeout() time.Duration {
	var total time.Duration
	for _, budget := range []time.Duration{
		restReadTimeout,
		embedding.HTTPCallBudget(),
		tx.DefaultNonceLeaseMaxWait,
		broadcastTxCommitTimeout(),
		restWriteTimeoutHeadroom,
	} {
		if budget >= maxRESTWriteTimeout-total {
			return maxRESTWriteTimeout
		}
		total += budget
	}
	return total
}

func (s *Server) newHTTPServer(addr string, tlsConfig *tls.Config) *http.Server {
	return &http.Server{
		Addr:         addr,
		Handler:      s.router,
		TLSConfig:    tlsConfig,
		ReadTimeout:  restReadTimeout,
		WriteTimeout: restWriteTimeout(),
		IdleTimeout:  60 * time.Second,
	}
}

// Shutdown gracefully shuts down the server.
func (s *Server) Shutdown(ctx context.Context) error {
	if s.httpServer != nil {
		return s.httpServer.Shutdown(ctx)
	}
	return nil
}
