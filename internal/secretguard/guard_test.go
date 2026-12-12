package secretguard

import "testing"

func TestGuard(t *testing.T) {
	for _, s := range []string{"api_key = synthetic-marker", "Authorization: Bearer synthetic-marker", "-----BEGIN PRIVATE KEY-----", "\"password\":\"test\"", "password=sage://secrets/1234567890abcdef1234567890abcdef token=other"} {
		if !InArguments([]any{map[string]any{"note": s}}) {
			t.Errorf("missed %q", s)
		}
	}
	for _, s := range []string{"the password was rotated", "password: sage://secrets/1234567890abcdef1234567890abcdef", "token count = 500"} {
		if Contains(s) {
			t.Errorf("unexpected rejection: %q", s)
		}
	}
}
