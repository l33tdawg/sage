package web

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestImport_FilteredMessagesStayFiltered(t *testing.T) {
	for _, data := range []string{
		`[{"role":"system","content":"internal instructions"},{"role":"tool","content":"internal result"}]`,
		`[{"role":"tool","content":"internal result"}]`,
	} {
		rows, source, notes, err := detectAndParseJSON([]byte(data))
		require.NoError(t, err)
		require.Equal(t, "openai-messages", source)
		require.NotEmpty(t, notes)
		require.Empty(t, rows)
	}
	for _, data := range []string{
		`{"conversations":[{"messages":[{"role":"user","content":"question"},{"role":"tool","content":"internal result"}]}]}`,
		`{"chats":[{"messages":[{"role":"user","content":"question"},{"role":"tool","content":"internal result"}]}]}`,
	} {
		rows, _, _, err := detectAndParseJSON([]byte(data))
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Contains(t, rows[0].Content, "question")
		require.NotContains(t, rows[0].Content, "internal result")
	}
}

func TestImport_ClaudeCodeKeepsFollowupAlongsideToolResult(t *testing.T) {
	data := `{"sessionId":"1","type":"user","message":{"role":"user","content":"do the proposed work"}}
{"sessionId":"1","type":"user","message":{"role":"user","content":[{"type":"tool_result","content":"private tool output"},{"type":"text","text":"actually cancel that"}]}}`
	rows, _, notes, err := parseJSONL([]byte(data))
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Empty(t, notes)
	require.Contains(t, rows[0].Content, "actually cancel that")
	require.NotContains(t, rows[0].Content, "private tool output")
}

func TestImport_RejectsPartialOrMixedBackup(t *testing.T) {
	const good = `{"memory_id":"one","domain_tag":"general","content":"valid"}`
	for _, bad := range []string{
		`null`, `{}`, `{"role":"user","content":"wrong file"}`,
		`{"memory_id":"two","domain_tag":"general"}`,
	} {
		t.Run(bad, func(t *testing.T) {
			rows, _, _, err := parseJSONL([]byte(good + "\n" + bad))
			require.ErrorContains(t, err, "record 2")
			require.Empty(t, rows)
		})
	}
	plain := `{"role":"user","content":"valid conversation"}`
	rows, _, _, err := parseJSONL([]byte(strings.Join([]string{plain, good}, "\n")))
	require.ErrorContains(t, err, "mixed JSONL")
	require.Empty(t, rows)
}

func TestImport_BlankBackupRowsDoNotDisplaceTaskIDs(t *testing.T) {
	data := `{"memory_id":"blank-task","domain_tag":"scope","memory_type":"task","content":" \t\n\u00a0 "}
{"memory_id":"blank","domain_tag":"scope","content":""}
{"memory_id":"forgotten","domain_tag":"scope","status":"deprecated","content":"secret"}
{"memory_id":"remote","domain_tag":"scope","copy_origin":{},"content":"copy"}
{"memory_id":"fact","domain_tag":"scope","memory_type":"fact","content":" original "}
{"memory_id":"task","domain_tag":"scope","memory_type":"task","content":"keep this"}`
	ids := map[int]string{}
	rows, source, notes, err := parseJSONLWithTasks([]byte(data), ids)
	require.NoError(t, err)
	require.Equal(t, "sage-backup", source)
	require.Len(t, rows, 2)
	require.Equal(t, " original ", rows[0].Content)
	require.Equal(t, "keep this", rows[1].Content)
	require.Equal(t, map[int]string{1: "task"}, ids)
	require.Equal(t, restoreSummary{Facts: 1, Observations: 1, TasksAsObservations: 1}, summarizeRestore(rows))
	require.Len(t, notes, 3)
	require.Contains(t, strings.Join(notes, "\n"), "2 blank")
}

func TestImport_UnsupportedBackupManifestRejectsFollowingRows(t *testing.T) {
	const data = `{"record_type":"sage_backup_manifest","sage_backup_version":9}
{"memory_id":"one","domain_tag":"scope","content":"do not read this as v1"}`
	rows, _, _, err := parseJSONL([]byte(data))
	require.ErrorContains(t, err, "manifest")
	require.Empty(t, rows)
}
