package web

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

type onboardingPreferences struct {
	values map[string]string
	err    error
}

func (s *onboardingPreferences) GetPreference(_ context.Context, key string) (string, error) {
	if s.err != nil {
		return "", s.err
	}
	return s.values[key], nil
}

func (s *onboardingPreferences) SetPreference(_ context.Context, key, value string) error {
	if s.err != nil {
		return s.err
	}
	if s.values == nil {
		s.values = make(map[string]string)
	}
	s.values[key] = value
	return nil
}

func (s *onboardingPreferences) GetAllPreferences(_ context.Context) (map[string]string, error) {
	if s.err != nil {
		return nil, s.err
	}
	values := make(map[string]string, len(s.values))
	for key, value := range s.values {
		values[key] = value
	}
	return values, nil
}

func TestGetOnboardingReportsUnreadableStateInsteadOfDone(t *testing.T) {
	h := &DashboardHandler{
		prefStore: &onboardingPreferences{err: errors.New("database is locked")},
	}
	response := httptest.NewRecorder()
	h.handleGetOnboarding(
		response,
		httptest.NewRequest(http.MethodGet, "/v1/dashboard/settings/onboarding", nil),
	)

	require.Equal(t, http.StatusServiceUnavailable, response.Code)
	require.JSONEq(t, `{"error":"could not read onboarding state"}`, response.Body.String())
}

func TestGetOnboardingDefaultsOnlyWhenPersistenceIsAbsent(t *testing.T) {
	withoutStore := &DashboardHandler{}
	response := httptest.NewRecorder()
	withoutStore.handleGetOnboarding(
		response,
		httptest.NewRequest(http.MethodGet, "/v1/dashboard/settings/onboarding", nil),
	)
	require.Equal(t, http.StatusOK, response.Code)
	require.JSONEq(t, `{"done":true}`, response.Body.String())

	preferences := &onboardingPreferences{}
	fresh := &DashboardHandler{prefStore: preferences}
	response = httptest.NewRecorder()
	fresh.handleGetOnboarding(
		response,
		httptest.NewRequest(http.MethodGet, "/v1/dashboard/settings/onboarding", nil),
	)
	require.Equal(t, http.StatusOK, response.Code)
	require.JSONEq(t, `{"done":false}`, response.Body.String())

	preferences.values = map[string]string{"onboarding_done": "1"}
	response = httptest.NewRecorder()
	fresh.handleGetOnboarding(
		response,
		httptest.NewRequest(http.MethodGet, "/v1/dashboard/settings/onboarding", nil),
	)
	require.Equal(t, http.StatusOK, response.Code)
	require.JSONEq(t, `{"done":true}`, response.Body.String())
}
