package web

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/l33tdawg/sage/internal/memory"
	"github.com/l33tdawg/sage/internal/store"
	"github.com/stretchr/testify/require"
)

func TestImportProviderRoundTrip(t *testing.T) {
	zip := createZip(t, "conversations.json", []byte(`[{"title":"Trip","mapping":{"root":{"id":"root","children":["msg"]},"msg":{"id":"msg","parent":"root","message":{"author":{"role":"user"},"content":{"parts":["Review the itinerary before departure."]}}}}}]`))
	for _, c := range []struct{ source, file, data string }{
		{"chatgpt", "export.zip", string(zip)},
		{"claude", "conversations.json", `[{"name":"Trip","chat_messages":[{"sender":"human","text":"Review the itinerary before departure."}]}]`},
		{"gemini", "MyActivity.json", `[{"header":"Gemini Apps","title":"Review the itinerary before departure.","time":"2026-01-15T10:30:00Z"}]`},
		{"grok", "prod-grok-backend.json", `{"conversations":[{"title":"Trip","messages":[{"role":"user","content":"Review the itinerary before departure."},{"role":"assistant","content":"Ready"}]}]}`},
		{"claude-code", "session.jsonl", `{"sessionId":"a","type":"user","message":{"role":"user","content":"Review the itinerary before departure."},"timestamp":"2026-01-15T10:30:00Z"}`},
		{"openai-messages", "chat.json", `[{"role":"user","content":"Review the itinerary before departure."},{"role":"assistant","content":"Ready"}]`},
		{"sage-backup", "backup.jsonl", `{"memory_id":"original","content":"Review the itinerary before departure.","memory_type":"observation","domain_tag":"travel","confidence_score":0.85,"status":"committed","created_at":"2026-01-01T00:00:00Z"}
{"memory_id":"other","content":"Review the itinerary before departure.","memory_type":"task","task_status":"in_progress","assignee":"old-owner","domain_tag":"review","confidence_score":0.85,"status":"committed","created_at":"2026-01-01T00:00:00Z"}`},
	} {
		t.Run(c.source, func(t *testing.T) {
			h, db := newTestHandler(t)
			router := testRouter(h)
			var body bytes.Buffer
			form := multipart.NewWriter(&body)
			file, err := form.CreateFormFile("file", c.file)
			require.NoError(t, err)
			_, err = file.Write([]byte(c.data))
			require.NoError(t, err)
			require.NoError(t, form.Close())
			post := func(action, kind string, b *bytes.Buffer) []byte {
				t.Helper()
				req := httptest.NewRequest(http.MethodPost, "/v1/dashboard/import/"+action, b)
				req.Header.Set("Content-Type", kind)
				markLocalCEREBRUM(h, req)
				w := httptest.NewRecorder()
				router.ServeHTTP(w, req)
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				return w.Body.Bytes()
			}
			var preview struct {
				ID       string `json:"import_id"`
				Progress string `json:"progress_id"`
				Source   string
				Total    int
				Previews []importPreview
				Restore  *restoreSummary
				Errors   []string
			}
			require.NoError(t, json.Unmarshal(post("preview", form.FormDataContentType(), &body), &preview))
			require.Equal(t, c.source, preview.Source)
			expected := 1
			if c.source == "sage-backup" {
				expected = 2
				require.Equal(t, &restoreSummary{Observations: 2, TasksAsObservations: 1}, preview.Restore)
				require.Len(t, preview.Errors, 1)
				require.Contains(t, preview.Errors[0], "Repeated content")
			} else {
				require.Empty(t, preview.Errors)
			}
			require.Equal(t, expected, preview.Total)
			require.Len(t, preview.Previews, expected)
			require.Contains(t, preview.Previews[0].Content, "itinerary")
			ctx := context.Background()
			_, total, err := db.ListMemories(ctx, store.ListOptions{Limit: 5})
			require.NoError(t, err)
			require.Zero(t, total)
			confirm, err := json.Marshal(map[string]string{"import_id": preview.ID})
			require.NoError(t, err)
			var result importResult
			require.NoError(t, json.Unmarshal(post("confirm", "application/json", bytes.NewBuffer(confirm)), &result))
			require.NotEmpty(t, preview.Progress)
			require.Equal(t, preview.Progress, result.ProgressID)
			require.Equal(t, expected, result.Imported)
			require.Equal(t, importOutcomes{Local: expected}, result.Outcomes)
			records, total, err := db.ListMemories(ctx, store.ListOptions{Limit: 5})
			require.NoError(t, err)
			require.Equal(t, expected, total)
			for _, m := range records {
				require.Contains(t, m.Content, "itinerary")
				require.Equal(t, memory.StatusProposed, m.Status)
				if c.source == "sage-backup" {
					require.Equal(t, memory.TypeObservation, m.MemoryType)
					require.Empty(t, m.TaskStatus)
					require.Empty(t, m.Assignee)
				}
			}
			if c.source == "sage-backup" {
				require.Len(t, result.TaskRestores, 1)
				link := result.TaskRestores[0]
				require.Equal(t, "other", link.FileID)
				require.NotEqual(t, link.FileID, link.ObservationID)
				row, err := db.GetMemory(ctx, link.ObservationID)
				require.NoError(t, err)
				require.Len(t, link.ContentHash, 64)
				require.Equal(t, hex.EncodeToString(row.ContentHash), link.ContentHash)
				require.Equal(t, "review", row.DomainTag, "identical text in travel is not the task")
			} else {
				require.Empty(t, result.TaskRestores)
			}
			if expected == 2 {
				require.NotEqual(t, records[0].DomainTag, records[1].DomainTag)
			}
		})
	}
}
