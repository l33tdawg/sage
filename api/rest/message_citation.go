package rest

import (
	"context"
	"github.com/l33tdawg/sage/api/rest/middleware"
	"github.com/l33tdawg/sage/internal/store"
	"net/http"
)

type citationStore interface {
	StageMessageCitation(context.Context, string, string, string, func(string, string) bool) (string, error)
	ClaimMessageCitation(context.Context, string, string, string, []byte, func(string, string) bool) error
	ReleaseMessageCitation(context.Context, string, string) error
}

func (s *Server) citationVisible(from, to string) bool {
	for _, id := range []string{from, to} {
		root, err := s.appV23IsRootIdentity(id)
		if err != nil || root {
			return false
		}
	}
	return true
}

func (s *Server) citationWriter(w http.ResponseWriter, agent string) citationStore {
	if !s.requireAppV23ActiveOrdinaryAgent(w, agent, "message citations") {
		return nil
	}
	cs, ok := s.store.(citationStore)
	if !ok {
		writeProblem(w, http.StatusNotImplemented, "Message citations unavailable", "This node does not support local citations.")
		return nil
	}
	return cs
}

func (s *Server) handleMessageCitation(w http.ResponseWriter, r *http.Request) {
	agent := middleware.ContextAgentID(r.Context())
	cs := s.citationWriter(w, agent)
	if cs == nil {
		return
	}
	var req struct {
		MessageID string `json:"message_id"`
		Part      string `json:"part"`
	}
	if err := decodeJSON(r, &req); err != nil || req.MessageID == "" || (req.Part != "request" && req.Part != "reply") {
		writeProblem(w, 400, "Invalid citation", "Provide a message_id and a part of request or reply.")
		return
	}
	token, err := cs.StageMessageCitation(r.Context(), agent, req.MessageID, req.Part, s.citationVisible)
	if err != nil {
		writeProblem(w, 400, "Citation unavailable", "Cannot cite this message part.")
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"citation_id": token, "expires_in_seconds": int64(store.UnclaimedEvidenceTTL.Seconds())})
}
