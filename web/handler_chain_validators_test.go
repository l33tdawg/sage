package web

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChainValidatorsReturnsCanonicalScopeIdentity(t *testing.T) {
	pubKey := bytes.Repeat([]byte{0x42}, 32)
	rpc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/validators", r.URL.Path)
		assert.Equal(t, "100", r.URL.Query().Get("per_page"))
		_ = json.NewEncoder(w).Encode(map[string]any{
			"result": map[string]any{
				"total": "1",
				"validators": []map[string]any{{
					"address": "COMET-ADDRESS",
					"pub_key": map[string]string{
						"type":  "tendermint/PubKeyEd25519",
						"value": base64.StdEncoding.EncodeToString(pubKey),
					},
					"voting_power":      "7",
					"proposer_priority": "0",
				}},
			},
		})
	}))
	defer rpc.Close()

	handler := &DashboardHandler{CometBFTRPC: rpc.URL}
	rr := httptest.NewRecorder()
	handler.handleChainValidators(rr, httptest.NewRequest(http.MethodGet, "/v1/dashboard/chain/validators", nil))
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

	var body struct {
		Count      int `json:"count"`
		Validators []struct {
			Address string `json:"address"`
			AgentID string `json:"agent_id"`
			PubKey  struct {
				Value string `json:"value"`
			} `json:"pub_key"`
		} `json:"validators"`
	}
	require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &body))
	require.Equal(t, 1, body.Count)
	require.Len(t, body.Validators, 1)
	assert.Equal(t, "COMET-ADDRESS", body.Validators[0].Address)
	assert.Equal(t, hex.EncodeToString(pubKey), body.Validators[0].AgentID)
	assert.Equal(t, base64.StdEncoding.EncodeToString(pubKey), body.Validators[0].PubKey.Value)
}

func TestChainValidatorsRequiresCompleteSnapshot(t *testing.T) {
	for _, mode := range []string{"complete", "second page unavailable", "truncated", "height changed", "total changed", "duplicate", "bad power", "excess power"} {
		t.Run(mode, func(t *testing.T) {
			rpc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				second := r.URL.Query().Get("page") == "2"
				height, total := "77", "101"
				start, end := 0, 100
				if second {
					assert.Equal(t, "77", r.URL.Query().Get("height"))
					start, end = 100, 101
					switch mode {
					case "second page unavailable":
						w.WriteHeader(http.StatusServiceUnavailable)
					case "truncated":
						end = start
					case "height changed":
						height = "78"
					case "total changed":
						total = "102"
					case "duplicate":
						start, end = 0, 1
					}
				}
				var rows []map[string]any
				for i := start; i < end; i++ {
					power := "7"
					if second && mode == "bad power" {
						power = "not known"
					}
					if second && mode == "excess power" {
						power = "1152921504606846975"
					}
					key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{byte(i)}, 32))
					rows = append(rows, map[string]any{"pub_key": map[string]string{"value": key}, "voting_power": power})
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"total": total, "block_height": height, "validators": rows}})
			}))
			defer rpc.Close()
			h := &DashboardHandler{CometBFTRPC: rpc.URL}
			rr := httptest.NewRecorder()
			h.handleChainValidators(rr, httptest.NewRequest(http.MethodGet, "/v1/dashboard/chain/validators", nil))
			var data struct {
				Height     string `json:"block_height"`
				Total      string `json:"total_voting_power"`
				Count      int
				Validators []json.RawMessage
				Error      string
			}
			require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &data))
			if mode == "complete" {
				require.Empty(t, data.Error)
				require.Equal(t, "77", data.Height)
				require.Equal(t, 101, data.Count)
				require.Len(t, data.Validators, 101)
				require.Equal(t, "707", data.Total)
			} else {
				require.NotEmpty(t, data.Error)
				require.Zero(t, data.Count)
				require.Empty(t, data.Validators)
				require.Equal(t, "0", data.Total)
			}
		})
	}
}

func TestChainValidatorsKeepsRequestsOnConfiguredRPC(t *testing.T) {
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("validator lookup followed a redirect")
	}))
	defer other.Close()
	rpc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/validators", r.URL.Path)
		assert.Equal(t, "7", r.URL.Query().Get("height"))
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	}))
	defer rpc.Close()

	h := &DashboardHandler{CometBFTRPC: rpc.URL}
	rr := httptest.NewRecorder()
	h.handleChainValidators(rr, httptest.NewRequest(http.MethodGet, "/v1/dashboard/chain/validators?height=7", nil))
	require.Equal(t, http.StatusOK, rr.Code)
	require.Contains(t, rr.Body.String(), "invalid validator page")
}

func TestChainValidatorsAtExactHeight(t *testing.T) {
	const requested = "9007199254740993"
	rpc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		height := r.URL.Query().Get("height")
		if height != requested && height != "15" {
			t.Errorf("unexpected RPC height %q", height)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{
			"block_height": requested, "total": "1",
			"validators": []map[string]any{{
				"pub_key":      map[string]string{"value": base64.StdEncoding.EncodeToString(make([]byte, 32))},
				"voting_power": "7",
			}},
		}})
	}))
	defer rpc.Close()
	h := &DashboardHandler{CometBFTRPC: rpc.URL}
	for _, height := range []string{requested, "15", "0", "01", "-1", "", "5&height=7", "9223372036854775808"} {
		rr := httptest.NewRecorder()
		h.handleChainValidators(rr, httptest.NewRequest(http.MethodGet, "/v1/dashboard/chain/validators?height="+height, nil))
		var data struct {
			Height     string `json:"block_height"`
			Validators []json.RawMessage
			Error      string
		}
		require.NoError(t, json.Unmarshal(rr.Body.Bytes(), &data))
		if height == requested {
			require.Equal(t, requested, data.Height)
			require.Len(t, data.Validators, 1)
		} else {
			require.NotEmpty(t, data.Error, height)
			require.Empty(t, data.Validators)
		}
	}
}
