package rest

import (
	"context"
	"errors"
	"time"

	"github.com/l33tdawg/sage/internal/memory"
)

// TaskHandoffWriteAccess checks the signed task-status policy without claiming
// work. The dashboard separately verifies the operator, roster and task read.
// A disagreement about identity or disclosure is not a read-only grant.
func (s *Server) TaskHandoffWriteAccess(ctx context.Context, id string, task *memory.MemoryRecord) (bool, error) {
	if !s.isPostV23ForNextTx() {
		return false, errAccessControlOperational
	}
	active, err := s.appV23ActiveOrdinaryAgent(id)
	if err != nil || !active {
		return false, errAccessControlOperational
	}
	decision, err := s.evaluateAppV23RecordDisclosure(id, task, time.Now())
	if err != nil || !decision.Allowed {
		return false, errAccessControlOperational
	}
	err = s.checkDomainAccess(ctx, id, task.DomainTag, "write")
	if errors.Is(err, errAccessControlOperational) {
		return false, err
	}
	return err == nil, nil
}
