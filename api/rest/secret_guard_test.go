package rest

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSubmitMemoryRejectsCredentialBeforeStorage(t *testing.T) {
	r := httptest.NewRequest("POST", "/v1/memory/submit", strings.NewReader("{\"content\":\"password: synthetic-marker\", \"memory_type\":\"fact\"}"))
	w := httptest.NewRecorder()
	new(Server).handleSubmitMemory(w, r)
	require.Equal(t, 400, w.Code)
	require.Contains(t, w.Body.String(), "Possible credential")
	require.NotContains(t, w.Body.String(), "synthetic-marker")
}
