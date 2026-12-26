package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cmted "github.com/cometbft/cometbft/crypto/ed25519"
	"github.com/cometbft/cometbft/p2p"
	"github.com/cometbft/cometbft/privval"
	rpctypes "github.com/cometbft/cometbft/rpc/jsonrpc/types"
	cmttypes "github.com/cometbft/cometbft/types"
	"github.com/go-chi/chi/v5"
	sageabci "github.com/l33tdawg/sage/internal/abci"
	"github.com/l33tdawg/sage/internal/governance"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/l33tdawg/sage/internal/tx"
	"github.com/l33tdawg/sage/web"
	"github.com/stretchr/testify/require"
)

// Each validator has independent consensus, application and projection stores.
// The dashboard stays attached to the fourth validator during a rolling restart.
func TestDashboardBlocksQuorumRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("starts four loopback validators")
	}
	t.Setenv("SAGE_HOME", t.TempDir())
	var signers [4]ed25519.PrivateKey
	_, agent, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	bootstrap := &VendoredAgentBootstrapConfig{HomeDomain: "private-home", Clearance: 1}
	doc := cmttypes.GenesisDoc{ChainID: "dashboard-quorum", GenesisTime: time.Now().UTC(), ConsensusParams: cmttypes.DefaultConsensusParams()}
	doc.ConsensusParams.Version.App = sageabci.MaxSupportedAppVersion()
	var homes [4]string
	roster := make([]sageabci.FreshGenesisValidator, 0, len(homes))
	validators := make([]*cmttypes.Validator, 0, len(homes))
	for i := range homes {
		home := t.TempDir()
		homes[i] = home
		for _, dir := range []string{"config", "data"} {
			require.NoError(t, os.Mkdir(filepath.Join(home, dir), 0700))
		}
		cfg := vendoredCometConfig(home)
		_, signers[i], err = ed25519.GenerateKey(nil)
		require.NoError(t, err)
		pv := privval.NewFilePV(cmted.PrivKey(signers[i]), cfg.PrivValidatorKeyFile(), cfg.PrivValidatorStateFile())
		pv.Save()
		pub := pv.Key.PubKey
		roster = append(roster, sageabci.FreshGenesisValidator{ValidatorID: hex.EncodeToString(pub.Bytes()), Power: 10})
		validators = append(validators, cmttypes.NewValidator(pub, 10))
		doc.Validators = append(doc.Validators, cmttypes.GenesisValidator{Address: pub.Address(), PubKey: pub, Power: 10})
	}
	doc.AppState, err = freshGenesisAppStateWithKeys(doc.ChainID, doc.ConsensusParams.Version.App, signers[0], agent, bootstrap, roster)
	require.NoError(t, err)
	require.NoError(t, doc.ValidateAndComplete())
	set := cmttypes.NewValidatorSet(validators)
	remaining := cmttypes.NewValidatorSet(validators[:3])
	var effective int64
	expectedSet := func(height int64) *cmttypes.ValidatorSet {
		if effective > 0 && height >= effective {
			return remaining
		}
		return set
	}
	peers := make([]string, 0, len(homes))
	nodes := make([]*SageNodeController, 0, len(homes))
	projections := make([]*store.SQLiteStore, 0, len(homes))
	var dashboard *web.DashboardHandler
	browserMode := os.Getenv("SAGE_QUORUM_BROWSER")
	browser := browserMode != ""
	if browser {
		require.Contains(t, []string{"chromium", "webkit"}, browserMode)
	}
	for _, home := range homes {
		cfg := vendoredCometConfig(home)
		require.NoError(t, doc.SaveAs(cfg.GenesisFile()))
		key, err := p2p.LoadOrGenNodeKey(cfg.NodeKeyFile())
		require.NoError(t, err)
		addr := fmt.Sprintf("127.0.0.1:%d", freeLocalPort(t))
		cfg.P2P.ListenAddress = "tcp://" + addr
		cfg.P2P.AllowDuplicateIP = true
		cfg.Consensus.TimeoutCommit = 250 * time.Millisecond
		cfg.P2P.PersistentPeers = strings.Join(peers, ",")
		peers = append(peers, string(key.ID())+"@"+addr)
		app, bs, projection := openVendoredTestApp(t, filepath.Join(home, "badger"), filepath.Join(home, "projection.db"))
		t.Cleanup(func() { projection.Close(); bs.CloseBadger() })
		require.NoError(t, app.SetExpectedGovernanceDelegationDomain(doc.ChainID))
		if browser && home == homes[3] {
			t.Setenv("SAGE_UI_DIR", "")
			rpc := fmt.Sprintf("127.0.0.1:%d", freeLocalPort(t))
			cfg.RPC.ListenAddress = "tcp://" + rpc
			require.NoError(t, projection.SetPreference(t.Context(), "onboarding_done", "1"))
			dashboard = web.NewDashboardHandler(projection, "quorum-test")
			dashboard.CometBFTRPC = "http://" + rpc
			dashboard.BadgerStore = bs
			dashboard.AdminSigningKey = signers[0]
			dashboard.AppV23ActiveFn = app.IsAppV23ActiveForNextTx
			dashboard.AppV26ActiveFn = app.IsAppV26ActiveForNextTx
			dashboard.AppV30ActiveFn = app.IsAppV30ActiveForNextTx
			dashboard.LineageChainID = doc.ChainID
		}
		controller := startVendoredCometTestNodeWithConfig(t, cfg, home, app)
		t.Cleanup(func() {
			if err := controller.StopChain(); err != nil {
				t.Error(err)
			}
		})
		nodes = append(nodes, controller)
		projections = append(projections, projection)
	}
	observer := nodes[3]
	events := web.NewSSEBroadcaster()
	if browser {
		dashboard.SSE = events
	}
	client := events.Subscribe()
	defer events.Unsubscribe(client)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); observer.watchDashboardBlocks(ctx, events) }()
	defer func() { cancel(); <-done }()
	connected := func() bool { return observer.GetCometNode().Switch().Peers().Size() == 3 }
	require.Eventually(t, connected, 15*time.Second, 50*time.Millisecond)

	commitRaw := func(raw []byte) *cmttypes.Commit {
		t.Helper()
		rpc, err := nodes[0].GetCometNode().ConfigureRPC()
		require.NoError(t, err)
		result, err := rpc.BroadcastTxCommit(&rpctypes.Context{}, cmttypes.Tx(raw))
		require.NoError(t, err)
		require.Zero(t, result.CheckTx.Code, result.CheckTx.Log)
		require.Zero(t, result.TxResult.Code, result.TxResult.Log)
		store := nodes[1].GetCometNode().BlockStore()
		require.Eventually(t, func() bool { return store.Height() >= result.Height }, 10*time.Second, 50*time.Millisecond)
		block := store.LoadBlock(result.Height)
		require.NotNil(t, block)
		require.Equal(t, cmttypes.Txs{cmttypes.Tx(raw)}, block.Txs)
		commit := store.LoadSeenCommit(result.Height)
		require.NotNil(t, commit)
		require.Equal(t, block.Hash().String(), commit.BlockID.Hash.String())
		require.NoError(t, expectedSet(result.Height).VerifyCommit(doc.ChainID, commit.BlockID, result.Height, commit))
		return commit
	}
	check := func(commit *cmttypes.Commit, expected ...dashboardProposalChange) {
		t.Helper()
		timeout := time.After(15 * time.Second)
		for {
			select {
			case event := <-client:
				var frame struct {
					Data struct {
						Height          string                    `json:"height"`
						Hash            string                    `json:"block_hash"`
						Transactions    int                       `json:"transactions"`
						ValidatorUpdate bool                      `json:"validator_update"`
						Changes         []dashboardProposalChange `json:"proposal_changes"`
					} `json:"data"`
				}
				require.NoError(t, json.Unmarshal(bytes.TrimPrefix(event, []byte("event: block\ndata: ")), &frame))
				require.Equal(t, effective > 0 && frame.Data.Height == fmt.Sprint(effective-2), frame.Data.ValidatorUpdate, "validator update at block %s", frame.Data.Height)
				if frame.Data.Height != fmt.Sprint(commit.Height) {
					continue
				}
				require.Equal(t, commit.BlockID.Hash.String(), frame.Data.Hash)
				require.Equal(t, 1, frame.Data.Transactions)
				require.Equal(t, expected, frame.Data.Changes)
				require.NotContains(t, string(event), "Retire test validator")
				t.Logf("dashboard matched quorum commit at height %d", commit.Height)
				return
			case <-timeout:
				t.Fatalf("no dashboard block at height %d", commit.Height)
			}
		}
	}
	submit := func(nonce uint64) *cmttypes.Commit {
		t.Helper()
		return commitRaw(vendoredMemoryRaw(t, agent, bootstrap.HomeDomain, fmt.Sprintf("quorum activity %d", nonce), nonce))
	}
	first := submit(1)
	check(first)
	require.NoError(t, observer.StopChain())
	offline := submit(2)
	require.Greater(t, offline.Height, first.Height)
	require.NoError(t, observer.StartChain())
	require.Eventually(t, connected, 15*time.Second, 50*time.Millisecond)
	last := submit(3)
	require.Greater(t, last.Height, offline.Height)
	check(last)
	caughtUp := observer.GetCometNode().BlockStore().LoadBlock(offline.Height)
	require.NotNil(t, caughtUp)
	require.Equal(t, offline.BlockID.Hash.String(), caughtUp.Hash().String())

	// Validator zero is also the test chain's initial administrator. Its
	// proposal includes its vote; two other validators approve independently.
	govern := func(i int, parsed *tx.ParsedTx) *cmttypes.Commit {
		t.Helper()
		parsed.Nonce = 1
		parsed.Timestamp = time.Now()
		require.NoError(t, tx.SignTx(parsed, signers[i]))
		raw, err := tx.EncodeTx(parsed)
		require.NoError(t, err)
		return commitRaw(raw)
	}
	target := roster[3].ValidatorID
	var checkpoint func(string)
	if browser {
		checkpoint = watchQuorumBrowser(t, dashboard, browserMode)
		checkpoint("ready")
	}
	proposal := govern(0, &tx.ParsedTx{Type: tx.TxTypeGovPropose, GovPropose: &tx.GovPropose{
		Operation: tx.GovOpRemoveValidator, TargetID: target, Reason: "Retire test validator",
	}})

	id := governance.ComputeProposalID(roster[0].ValidatorID, proposal.Height, governance.OpRemoveValidator, target)
	check(proposal, dashboardProposalChange{"propose", id})
	// The operator lookup on the observing node must resolve the same ID,
	// first while votes are open and later at the exact execution height.
	lookup := func(status governance.ProposalStatus) *store.GovProposal {
		t.Helper()
		var record *store.GovProposal
		require.Eventually(t, func() bool {
			p, err := projections[3].GetGovProposal(ctx, id)
			if err != nil || p.Status != string(status) {
				return false
			}
			record = p
			return true
		}, 5*time.Second, 50*time.Millisecond)
		require.Equal(t, id, record.ProposalID)
		require.Equal(t, "remove_validator", record.Operation)
		require.Equal(t, proposal.Height, record.CreatedHeight)
		return record
	}
	require.Nil(t, lookup(governance.StatusVoting).ExecutedHeight)
	if browser {
		checkpoint("voting " + id)
	}
	for _, i := range []int{1, 2} {
		check(govern(i, &tx.ParsedTx{Type: tx.TxTypeGovVote, GovVote: &tx.GovVote{ProposalID: id, Decision: tx.VoteDecisionAccept}}), dashboardProposalChange{"vote", id})
	}
	effective = proposal.Height + governance.MinVotingBlocks + 2
	// A quiet SAGE does not mint empty blocks. Drive the voting window
	// with signed writes and verify each block against the expected set.
	for nonce := uint64(4); nonce <= 20; nonce++ {
		current := submit(nonce)
		check(current)
		if current.Height >= effective {
			executed := lookup(governance.StatusExecuted)
			require.NotNil(t, executed.ExecutedHeight)
			require.Equal(t, effective-2, *executed.ExecutedHeight)
			rpc, err := observer.GetCometNode().ConfigureRPC()
			require.NoError(t, err)
			for _, height := range []int64{effective - 1, effective} {
				view, err := rpc.Validators(&rpctypes.Context{}, &height, nil, nil)
				require.NoError(t, err)
				want := expectedSet(height)
				require.Equal(t, want.Size(), view.Total)
				require.Equal(t, height, view.BlockHeight)
				require.Equal(t, want.Hash(), cmttypes.NewValidatorSet(view.Validators).Hash())
			}
			if browser {
				checkpoint(fmt.Sprintf("verified %d %s", effective, target))
			}
			return
		}
	}
	t.Fatal("validator change did not take effect")
}

// Only run when explicitly requested: the default race suite needs no browser.
// The child reports what it observed, never receives the expected proposal ID
// or block heights. Disconnect its stream before stopping the observer.
func watchQuorumBrowser(t *testing.T, dashboard *web.DashboardHandler, mode string) func(string) {
	t.Helper()
	router := chi.NewRouter()
	dashboard.RegisterRoutes(router)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		router.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		server.CloseClientConnections()
		server.Close()
	})
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	cmd := exec.CommandContext(ctx, "node", "testdata/explorer-quorum.mjs", server.URL)
	if mode == "webkit" {
		cmd = exec.CommandContext(ctx, "swift", "testdata/explorer.swift", server.URL+"/ui/#/explore", "--quorum")
	}
	cmd.Dir = "../../web"
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		cancel()
		if cmd.ProcessState == nil {
			_ = cmd.Wait()
		}
	})
	scanner := bufio.NewScanner(out)
	return func(expected string) {
		t.Helper()
		require.True(t, scanner.Scan(), "browser stopped before %s", expected)
		require.Equal(t, expected, scanner.Text())
		t.Logf("browser: %s", expected)
		if strings.HasPrefix(expected, "verified ") {
			require.NoError(t, cmd.Wait())
		}
	}
}
