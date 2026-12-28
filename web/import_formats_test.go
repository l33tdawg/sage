package web

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
)

func TestImport_ChatGPTUsesCurrentBranchOnly(t *testing.T) {
	const data = `[{"title":"retry","current_node":"selected","mapping":{
		"root":{"parent":null,"children":["old","selected"],"message":{"author":{"role":"user"},"content":{"parts":["question"]}}},
		"old":{"parent":"root","message":{"author":{"role":"assistant"},"content":{"parts":["discarded"]}}},
		"selected":{"parent":"root","children":["later"],"message":{"author":{"role":"assistant"},"content":{"parts":["chosen"]}}},
		"later":{"parent":"selected","message":{"author":{"role":"user"},"content":{"parts":["later"]}}}
	}}]`
	records, notes, err := parseChatGPTJSON([]byte(data))
	require.NoError(t, err)
	require.Empty(t, notes)
	require.Len(t, records, 1)
	require.Equal(t, "[retry]\nuser: question\nassistant: chosen\n", records[0].Content)

	// A missing/cyclic parent must not expose the first response instead.
	for _, parent := range []string{"missing", "later"} {
		broken := strings.Replace(data, `"selected":{"parent":"root"`, `"selected":{"parent":"`+parent+`"`, 1)
		rows, notes, err := parseChatGPTJSON([]byte(broken))
		require.NoError(t, err)
		require.Empty(t, rows)
		require.NotEmpty(t, notes)
	}
}

func TestImport_ChatGPTZipReadsCompleteExportWithinBudget(t *testing.T) {
	const first = `[{"mapping":{"a":{"message":{"author":{"role":"user"},"content":{"parts":["first"]}}}}}]`
	const last = `[{"mapping":{"a":{"message":{"author":{"role":"user"},"content":{"parts":["last"]}}}}}]`
	build := func(second string) []byte {
		t.Helper()
		var buf bytes.Buffer
		w := zip.NewWriter(&buf)
		for _, file := range []struct{ name, content string }{
			{"export/profile.json", first},
			{"export/Conversations-000.JSON", first},
			{"export/conversations-001.json", second},
		} {
			f, err := w.Create(file.name)
			require.NoError(t, err)
			_, err = f.Write([]byte(file.content))
			require.NoError(t, err)
		}
		require.NoError(t, w.Close())
		return buf.Bytes()
	}
	archive := build(last)
	const budget = int64(len(first) + len(last))
	records, notes, err := parseChatGPTZipLimited(archive, budget)
	require.NoError(t, err)
	require.Empty(t, notes)
	require.Len(t, records, 2)
	require.Contains(t, records[0].Content, "first")
	require.Contains(t, records[1].Content, "last")

	records, _, err = parseChatGPTZipLimited(archive, budget-1)
	require.ErrorContains(t, err, "import limit")
	require.Empty(t, records)
	for _, bad := range []string{"[{", "null"} {
		records, _, err = parseChatGPTZip(build(bad))
		require.ErrorContains(t, err, "invalid ChatGPT JSON")
		require.Empty(t, records)
	}
}

func TestImport_JSONLAfterLargeToolOutput(t *testing.T) {
	large := strings.Repeat("x", 1<<20)
	for _, tc := range []struct{ source, first, tool, last string }{
		{"claude-code",
			`{"type":"user","sessionId":"a","message":{"role":"user","content":"first"}}`,
			`{"type":"user","sessionId":"a","message":{"role":"user","content":[{"type":"tool_result","content":"` + large + `"}]}}`,
			`{"type":"user","sessionId":"b","message":{"role":"user","content":"last"}}`},
		{"jsonl",
			`{"messages":[{"role":"user","content":"first"}]}`,
			`{"messages":[{"role":"tool","content":"` + large + `"}]}`,
			`{"messages":[{"role":"user","content":"last"}]}`},
	} {
		t.Run(tc.source, func(t *testing.T) {
			data := []byte(strings.Join([]string{tc.first, tc.tool, tc.last}, "\r\n"))
			rows, source, notes, err := parseJSONL(data)
			require.NoError(t, err)
			require.Equal(t, tc.source, source)
			require.Empty(t, notes)
			require.Len(t, rows, 2)
			require.Contains(t, rows[0].Content, "first")
			require.Contains(t, rows[1].Content, "last")
			rows, _, _, err = parseJSONL([]byte(tc.first + "\n{invalid\n" + tc.last))
			require.ErrorContains(t, err, "line 2")
			require.Empty(t, rows)
		})
	}
}

func TestImport_JSONLPlainTurnsMatchRoleContentArray(t *testing.T) {
	lines := []string{
		`{"role":"system","content":"not a turn"}`,
		`{"role":"user","content":"question"}`,
		`{"role":"tool","content":"not a reply"}`,
		`{"role":"assistant","content":[{"type":"text","text":"answer"}]}`,
	}
	rows, source, notes, err := parseJSONL([]byte(strings.Join(lines, "\n")))
	require.NoError(t, err)
	require.Equal(t, "jsonl", source)
	require.Empty(t, notes)
	require.Len(t, rows, 1)
	require.Equal(t, "chat-import", rows[0].DomainTag)
	require.Equal(t, "[question]\nuser: question\nassistant: answer\n", rows[0].Content)
	rows, _, _, err = parseJSONL([]byte(lines[1] + "\n" + `{"messages":[{"role":"user","content":"different format"}]}`))
	require.ErrorContains(t, err, "mixed JSONL")
	require.Empty(t, rows)
}

func TestImport_MarkdownSectionAfterLongLine(t *testing.T) {
	rows, notes := parseMarkdownImport("# Notes\n" + strings.Repeat("x", 70000) + "\n## Keep\nRemember the section on the last line.")
	require.Empty(t, notes)
	require.NotEmpty(t, rows)
	require.Contains(t, rows[len(rows)-1].Content, "Remember the section on the last line.")
}

func TestImport_UTF8ByteLimitsSurviveJSONTransport(t *testing.T) {
	title := strings.Repeat("a", 56)
	prompt := title + "🚀 example"
	long := strings.Repeat("x", maxMemoryContent-1)
	for _, tc := range []struct {
		name      string
		data      string
		want      string
		shortened bool
	}{
		{"generated title", `[{"role":"user","content":"` + prompt + `"}]`, "[" + title + "...]\nuser: " + prompt + "\n", false},
		{"conversation", `[{"name":"Chat","chat_messages":[{"sender":"human","text":"` + long[len("[Chat]\nhuman: "):] + `é-tail"}]}]`, "[Chat]\nhuman: " + long[len("[Chat]\nhuman: "):], true},
		{"takeout", `[{"header":"Gemini Apps","title":"` + long + `你-tail"}]`, long, true},
		{"generic", `[{"text":"` + long + `🚀-tail"}]`, long, true},
		{"exact fit", `[{"text":"` + long[1:] + `é"}]`, long[1:] + "é", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, _, notes, err := detectAndParseJSON([]byte(tc.data))
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.Equal(t, tc.shortened, len(notes) > 0)
			encoded, err := json.Marshal(rows[0].Content)
			require.NoError(t, err)
			var content string
			require.NoError(t, json.Unmarshal(encoded, &content))
			require.Equal(t, tc.want, content)
			hash := sha256.Sum256([]byte(content))
			require.Equal(t, hash[:], rows[0].ContentHash)
		})
	}

	input := strings.Repeat("a", maxChunkLen-1) + "🚀" + strings.Repeat("b", 40)
	chunks := splitAtSentences(input, maxChunkLen)
	require.Equal(t, input, strings.Join(chunks, ""))
	for _, chunk := range chunks {
		require.True(t, utf8.ValidString(chunk))
		require.LessOrEqual(t, len(chunk), maxChunkLen)
	}
}

func TestImport_MarkdownShortTail(t *testing.T) {
	input := strings.Repeat("x", maxChunkLen-1) + "🚀 end"
	records, notes := parseMarkdownImport(input)
	require.Empty(t, notes)
	var restored strings.Builder
	for _, record := range records {
		require.True(t, utf8.ValidString(record.Content))
		restored.WriteString(record.Content)
	}
	require.Equal(t, input, restored.String())

	records, notes = parseMarkdownImport("# First\nTiny.\n# Next\nA sufficiently long memory section.")
	require.Len(t, records, 1)
	require.Len(t, notes, 1)
	require.Contains(t, notes[0], "20 bytes")
}
