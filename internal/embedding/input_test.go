package embedding

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
)

func TestBoundInputKeepsShortTextUnchanged(t *testing.T) {
	text := "short memory"
	require.Equal(t, text, BoundInput(text))
}

func TestBoundInputCapsLongTextByRunes(t *testing.T) {
	text := strings.Repeat("é", MaxInputRunes+200)
	bounded := BoundInput(text)
	require.True(t, utf8.ValidString(bounded))
	require.Equal(t, MaxInputRunes, utf8.RuneCountInString(bounded))
	require.Equal(t, strings.Repeat("é", MaxInputRunes), bounded)
}

func TestOllamaClientSendsBoundedInput(t *testing.T) {
	var sent string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Input json.RawMessage `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := json.Unmarshal(request.Input, &sent); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"embeddings":[[0.1,0.2]]}`))
	}))
	defer server.Close()

	client := NewClientWithDimension(server.URL, "test-model", 2)
	_, err := client.Embed(context.Background(), strings.Repeat("é", MaxInputRunes+100))
	require.NoError(t, err)
	require.Equal(t, MaxInputRunes, utf8.RuneCountInString(sent))
}
