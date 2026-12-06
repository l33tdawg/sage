package orgpolicy

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// EquivocationResolution is the operator's durable disposition of one exact
// equivocation notice. Dismissal acknowledges the alarm; it never accepts or
// applies the conflicting policy.
type EquivocationResolution string

const (
	EquivocationAcknowledged EquivocationResolution = "acknowledged"
	EquivocationDismissed    EquivocationResolution = "dismissed"
)

var (
	ErrEquivocationNotFound = errors.New("orgpolicy: no equivocation notice is present")
	ErrEquivocationStale    = errors.New("orgpolicy: equivocation notice changed")
	ErrEquivocationConflict = errors.New("orgpolicy: equivocation acknowledgement changed concurrently")
)

type EquivocationAcknowledgement struct {
	OrgID          string                 `json:"org_id"`
	Revision       uint64                 `json:"revision"`
	ConflictDigest string                 `json:"conflict_digest"`
	Resolution     EquivocationResolution `json:"resolution"`
	Note           string                 `json:"note,omitempty"`
	AcknowledgedBy string                 `json:"acknowledged_by"`
	AcknowledgedAt int64                  `json:"acknowledged_at"`
	RevisionID     uint64                 `json:"revision_id"`
}

func equivocationAckKey(orgID string) string {
	return keyPrefix + "equiv-ack/" + seg(orgID)
}

func (s *Store) LoadEquivocationAcknowledgement(
	orgID string,
) (*EquivocationAcknowledgement, bool, error) {
	raw, err := s.kv.GetState(equivocationAckKey(orgID))
	if err != nil {
		return nil, false, fmt.Errorf("orgpolicy store: load equivocation acknowledgement: %w", err)
	}
	if raw == nil {
		return nil, false, nil
	}
	var acknowledgement EquivocationAcknowledgement
	if err := json.Unmarshal(raw, &acknowledgement); err != nil {
		return nil, false, fmt.Errorf("orgpolicy store: decode equivocation acknowledgement: %w", err)
	}
	return &acknowledgement, true, nil
}

// AcknowledgeEquivocation records a durable operator disposition bound to the
// exact currently stored conflict digest. expectedRevision is the revision_id
// last observed by the caller (zero for none). A concurrent correction causes
// ErrEquivocationConflict instead of overwriting a newer acknowledgement.
func (s *Store) AcknowledgeEquivocation(
	orgID, conflictDigest string,
	resolution EquivocationResolution,
	note, acknowledgedBy string,
	acknowledgedAt int64,
	expectedRevision uint64,
) (*EquivocationAcknowledgement, bool, error) {
	orgID = strings.TrimSpace(orgID)
	conflictDigest = strings.TrimSpace(conflictDigest)
	acknowledgedBy = strings.TrimSpace(acknowledgedBy)
	if orgID == "" || conflictDigest == "" || acknowledgedBy == "" || acknowledgedAt <= 0 {
		return nil, false, errors.New("orgpolicy: invalid equivocation acknowledgement")
	}
	if resolution != EquivocationAcknowledged && resolution != EquivocationDismissed {
		return nil, false, errors.New("orgpolicy: unsupported equivocation resolution")
	}
	if resolution == EquivocationDismissed && strings.TrimSpace(note) == "" {
		return nil, false, errors.New("orgpolicy: dismissal requires a note")
	}
	if len(note) > 2048 {
		return nil, false, errors.New("orgpolicy: equivocation note is too long")
	}

	noticeRaw, err := s.kv.GetState(equivKey(orgID))
	if err != nil {
		return nil, false, fmt.Errorf("orgpolicy store: read equivocation notice: %w", err)
	}
	if noticeRaw == nil {
		return nil, false, ErrEquivocationNotFound
	}
	var notice EquivocationNotice
	if decodeErr := json.Unmarshal(noticeRaw, &notice); decodeErr != nil {
		return nil, false, fmt.Errorf("orgpolicy store: decode equivocation notice: %w", decodeErr)
	}
	if notice.ConflictDigest != conflictDigest {
		return nil, false, ErrEquivocationStale
	}

	ackRaw, err := s.kv.GetState(equivocationAckKey(orgID))
	if err != nil {
		return nil, false, fmt.Errorf("orgpolicy store: read equivocation acknowledgement: %w", err)
	}
	var existing EquivocationAcknowledgement
	currentRevision := uint64(0)
	if ackRaw != nil {
		if decodeErr := json.Unmarshal(ackRaw, &existing); decodeErr != nil {
			return nil, false, fmt.Errorf("orgpolicy store: decode equivocation acknowledgement: %w", decodeErr)
		}
		currentRevision = existing.RevisionID
	}
	if ackRaw != nil &&
		existing.ConflictDigest == conflictDigest &&
		existing.Resolution == resolution &&
		existing.Note == note &&
		existing.AcknowledgedBy == acknowledgedBy {
		return &existing, false, nil
	}
	if expectedRevision != currentRevision {
		return nil, false, ErrEquivocationConflict
	}
	acknowledgement := EquivocationAcknowledgement{
		OrgID: orgID, Revision: notice.Revision,
		ConflictDigest: conflictDigest,
		Resolution:     resolution, Note: note,
		AcknowledgedBy: acknowledgedBy, AcknowledgedAt: acknowledgedAt,
		RevisionID: currentRevision + 1,
	}
	encoded, err := json.Marshal(acknowledgement)
	if err != nil {
		return nil, false, fmt.Errorf("orgpolicy store: encode equivocation acknowledgement: %w", err)
	}
	conditions := []KVCondition{{Key: equivKey(orgID), Value: noticeRaw}}
	if ackRaw == nil {
		conditions = append(conditions, KVCondition{Key: equivocationAckKey(orgID)})
	} else {
		conditions = append(conditions, KVCondition{Key: equivocationAckKey(orgID), Value: ackRaw})
	}
	applied, err := s.kv.CompareAndSetStatesAtomic(
		conditions,
		[]KVWrite{{Key: equivocationAckKey(orgID), Value: encoded}},
	)
	if err != nil {
		return nil, false, fmt.Errorf("orgpolicy store: persist equivocation acknowledgement: %w", err)
	}
	if !applied {
		return nil, false, ErrEquivocationConflict
	}
	return &acknowledgement, true, nil
}
