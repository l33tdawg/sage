package mcp

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSecretGuardBeforeDispatch(t *testing.T) {
	s := &Server{}
	s.tools = s.registerTools()
	for _, name := range []string{"sage_turn", "sage_remember", "sage_reflect", "sage_task", "sage_message_send", "sage_message_reply", "sage_pipe"} {
		b, err := json.Marshal(map[string]any{"name": name, "arguments": map[string]any{"content": "password = fake-test-marker"}})
		require.NoError(t, err)
		resp := s.handleToolsCall(context.Background(), &jsonRPCRequest{Params: b})
		require.Nil(t, resp.Error, name)
		require.Contains(t, resp.Result, "isError")
		data, err := json.Marshal(resp.Result)
		require.NoError(t, err)
		require.NotContains(t, string(data), "fake-test-marker")
	}
}
