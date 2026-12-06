package web

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/l33tdawg/sage/internal/store"
)

func requestTaintEvidenceRoute(
	t *testing.T,
	fixture appV23ProjectionRouteFixture,
	method, path string,
	body []byte,
) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, bytes.NewReader(body))
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	markLocalCEREBRUM(fixture.handler, req)
	rec := httptest.NewRecorder()
	fixture.router.ServeHTTP(rec, req)
	return rec
}

func TestTaintEvidenceOperatorSurfaceIsNodeLocalAndContentAddressed(t *testing.T) {
	fixture := newAppV23ProjectionRouteFixture(t, false)
	const domain = "research.taint"
	const decisionID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	evidence := []byte("operator supplied taint decision evidence")

	rec := requestTaintEvidenceRoute(
		t, fixture, http.MethodGet,
		"/v1/dashboard/memory/taint/evidence/config?domain="+domain, nil,
	)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var config taintEvidenceConfigResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &config))
	require.False(t, config.Enabled)
	require.Zero(t, config.Items)

	configBody, err := json.Marshal(taintEvidenceConfigRequest{
		Domain: domain, Enabled: ptr(true),
		MaxBytes: 4096, MaxItems: 8, MaxAgeSeconds: 3600,
	})
	require.NoError(t, err)
	rec = requestTaintEvidenceRoute(
		t, fixture, http.MethodPut,
		"/v1/dashboard/memory/taint/evidence/config", configBody,
	)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &config))
	require.True(t, config.Enabled)
	require.Equal(t, int64(4096), config.MaxBytes)

	uploadBody, err := json.Marshal(taintEvidenceUploadRequest{
		Domain: domain, DecisionID: decisionID,
		Evidence: base64.StdEncoding.EncodeToString(evidence),
	})
	require.NoError(t, err)
	rec = requestTaintEvidenceRoute(
		t, fixture, http.MethodPost,
		"/v1/dashboard/memory/taint/evidence", uploadBody,
	)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var uploaded taintEvidenceMutationResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &uploaded))
	require.Len(t, uploaded.Digest, 64)
	require.Equal(t, int64(1), uploaded.Usage.Items)
	require.Equal(t, int64(len(evidence)), uploaded.Usage.Bytes)

	rec = requestTaintEvidenceRoute(
		t, fixture, http.MethodGet,
		"/v1/dashboard/memory/taint/evidence?domain="+domain+"&digest="+uploaded.Digest, nil,
	)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, evidence, rec.Body.Bytes())
	require.Equal(t, "application/octet-stream", rec.Header().Get("Content-Type"))
	require.Equal(t, uploaded.Digest, rec.Header().Get("X-SAGE-Evidence-Digest"))
	require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))

	rec = requestTaintEvidenceRoute(
		t, fixture, http.MethodDelete,
		"/v1/dashboard/memory/taint/evidence?domain="+domain+"&digest="+uploaded.Digest, nil,
	)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var deleted taintEvidenceMutationResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &deleted))
	require.True(t, deleted.Deleted)
	require.Zero(t, deleted.Usage.Items)

	rec = requestTaintEvidenceRoute(
		t, fixture, http.MethodGet,
		"/v1/dashboard/memory/taint/evidence?domain="+domain+"&digest="+uploaded.Digest, nil,
	)
	require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
}

func TestTaintEvidenceOperatorSurfaceRejectsUnknownOrOversizedConfigFields(t *testing.T) {
	fixture := newAppV23ProjectionRouteFixture(t, false)
	const domain = "research.taint"

	for _, body := range []string{
		`{"domain":"research.taint","enabled":true,"max_bytes":1024,"max_items":4,"max_age_seconds":60,"extra":true}`,
		`{"domain":"research.taint","enabled":true,"max_bytes":1024,"max_items":4,"max_age_seconds":9223372036854775807}`,
		`{"domain":"research.taint","max_bytes":1024,"max_items":4,"max_age_seconds":60}`,
	} {
		rec := requestTaintEvidenceRoute(
			t, fixture, http.MethodPut,
			"/v1/dashboard/memory/taint/evidence/config", []byte(body),
		)
		require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		require.NotContains(t, rec.Body.String(), "operator supplied")
	}
	require.True(t, strings.Contains(
		requestTaintEvidenceRoute(
			t, fixture, http.MethodGet,
			"/v1/dashboard/memory/taint/evidence/config?domain="+domain, nil,
		).Body.String(),
		`"enabled":false`,
	))
}

func TestTaintEvidenceRequiresCurrentRootOrExactDomainOwner(t *testing.T) {
	fixture := newAppV23ProjectionRouteFixture(t, false)
	bootstrapID, err := fixture.badger.GetDomainOwner("bootstrap.home")
	require.NoError(t, err)
	require.NotEmpty(t, bootstrapID)
	root, err := fixture.badger.GetAppV23Root()
	require.NoError(t, err)
	enrollment, err := fixture.badger.GetAppV23Enrollment(bootstrapID)
	require.NoError(t, err)
	role, err := fixture.badger.GetAppV23Role(bootstrapID)
	require.NoError(t, err)
	require.NoError(t, fixture.badger.SetAppV23Policy(
		root.CredentialID,
		bootstrapID,
		store.AppV23RoleAdmin,
		enrollment.Profile,
		store.AppV23ProfileStandard,
		4,
		store.AgentCapabilityReadAllDomains,
		role.Revision,
		enrollment.Revision,
		2,
	))

	bootstrapReq := httptest.NewRequest(
		http.MethodGet,
		"/v1/dashboard/memory/taint/evidence/config?domain=bootstrap.home",
		nil,
	).WithContext(context.WithValue(
		context.Background(), verifiedDashboardAgentKey{}, bootstrapID,
	))
	markLocalCEREBRUM(fixture.handler, bootstrapReq)
	rec := httptest.NewRecorder()
	require.True(t, fixture.handler.authorizeTaintEvidenceDomain(
		rec, bootstrapReq, "bootstrap.home",
	))

	require.NoError(t, fixture.badger.RegisterDomain("root.only", root.PrincipalID, "", 1))
	bootstrapReq = httptest.NewRequest(
		http.MethodGet,
		"/v1/dashboard/memory/taint/evidence/config?domain=root.only",
		nil,
	).WithContext(context.WithValue(
		context.Background(), verifiedDashboardAgentKey{}, bootstrapID,
	))
	markLocalCEREBRUM(fixture.handler, bootstrapReq)
	rec = httptest.NewRecorder()
	require.False(t, fixture.handler.authorizeTaintEvidenceDomain(
		rec, bootstrapReq, "root.only",
	))
	require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())

	rootReq := httptest.NewRequest(
		http.MethodGet,
		"/v1/dashboard/memory/taint/evidence/config?domain=root.only",
		nil,
	)
	markLocalCEREBRUM(fixture.handler, rootReq)
	rec = httptest.NewRecorder()
	require.True(t, fixture.handler.authorizeTaintEvidenceDomain(
		rec, rootReq, "root.only",
	))
}

func ptr[T any](value T) *T {
	return &value
}
