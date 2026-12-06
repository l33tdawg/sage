package orgpolicy

import "fmt"

type JudgePin struct {
	ModelTag      string
	GGUFSHA256    string
	BlobSHA256    string
	ChecksVersion string
}

func PinFromPolicy(p *Policy) (JudgePin, error) {
	if p == nil {
		return JudgePin{}, fmt.Errorf("orgpolicy: accepted policy body is unavailable")
	}
	return JudgePin{
		ModelTag:      p.Payload.Judge.ModelTag,
		GGUFSHA256:    p.Payload.Judge.GGUFSHA256,
		BlobSHA256:    p.Payload.Judge.BlobSHA256,
		ChecksVersion: p.Payload.ChecksVersion,
	}, nil
}

// VerifyFleetJudgePin requires the actual local judge identity to match every
// signed fleet policy this node has accepted. A non-fleet node has no policy
// constraint. Missing body state or a conflicting multi-org pin fails closed.
func (s *Store) VerifyFleetJudgePin(actual JudgePin) error {
	_, err := s.CheckFleetJudgePin(actual)
	return err
}

// CheckFleetJudgePin also reports whether this node is fleet-managed. The voter
// uses false,nil to preserve non-fleet behavior and true,error to hold when a
// signed pin cannot be satisfied.
func (s *Store) CheckFleetJudgePin(actual JudgePin) (bool, error) {
	orgs, err := s.FleetOrgs()
	if err != nil {
		return false, fmt.Errorf("orgpolicy: list fleet orgs: %w", err)
	}
	managed := len(orgs) > 0
	for _, orgID := range orgs {
		accepted, body, err := s.LoadAcceptedPolicy(orgID)
		if err != nil {
			return managed, fmt.Errorf("orgpolicy: load accepted policy for %s: %w", orgID, err)
		}
		if accepted.Revision == 0 || body == nil {
			return managed, fmt.Errorf("orgpolicy: fleet org %s has no verified accepted policy body", orgID)
		}
		expected, err := PinFromPolicy(body)
		if err != nil {
			return managed, err
		}
		if actual != expected {
			return managed, fmt.Errorf("orgpolicy: local judge does not match signed fleet pin for org %s", orgID)
		}
	}
	return managed, nil
}
