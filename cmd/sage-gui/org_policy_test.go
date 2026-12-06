package main

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOrgPolicyCLIStatusAndAcknowledgement(t *testing.T) {
	var calls []string
	var ackBody map[string]any
	orgTokenNode(t, func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.Method+" "+r.URL.Path)
		switch r.Method {
		case http.MethodGet:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"accepted":{"revision":4},"current":true,"operations":[]}`))
		case http.MethodPost:
			require.NoError(t, json.NewDecoder(r.Body).Decode(&ackBody))
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"acknowledgement":{"conflict_digest":"` + ackBody["conflict_digest"].(string) + `","resolution":"acknowledged","revision_id":1,"acknowledged_by":"operator"}}`))
		}
	})

	out, err := captureOrgTokenStdout(t, func() error {
		return runOrgPolicyStatus([]string{"--org", "org-a"})
	})
	require.NoError(t, err)
	assert.Contains(t, out, `"revision": 4`)

	digest := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	out, err = captureOrgTokenStdout(t, func() error {
		return runOrgPolicyAck([]string{
			"--org", "org-a", "--digest", digest,
			"--note", "reviewed", "--expected-revision", "0",
		})
	})
	require.NoError(t, err)
	assert.Contains(t, out, "Org equivocation acknowledged")
	assert.Equal(t, digest, ackBody["conflict_digest"])
	assert.Equal(t, "reviewed", ackBody["note"])
	assert.Equal(t, float64(0), ackBody["expected_revision"])
	assert.Equal(t, []string{
		"GET /v1/org/org-a/policy",
		"POST /v1/org/org-a/policy/equivocation/ack",
	}, calls)
}

func TestOrgPolicyCLIHelpAndValidationDoNotCallNode(t *testing.T) {
	orgTokenNode(t, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("invalid/help invocation called node: %s %s", r.Method, r.URL.Path)
	})
	out, err := captureOrgTokenStdout(t, func() error {
		return runOrgPolicyAck([]string{"--org", "org-a", "--help"})
	})
	require.NoError(t, err)
	assert.Contains(t, out, "sage-gui org-policy ack")
	require.Error(t, runOrgPolicyAck([]string{"--digest", "aaa"}))
	require.Error(t, runOrgPolicyAck([]string{
		"--org", "org-a", "--digest", "aaa", "--expected-revision", "-1",
	}))
}
