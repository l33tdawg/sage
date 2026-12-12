// Package secretguard catches common accidental disclosures at ingress.
// It is not a consensus rule or a general-purpose secret classifier.
package secretguard

import "regexp"

const Guidance = "Never put passwords, tokens or private keys in SAGE tools, memories or messages. Ask the operator to store them locally with sage-gui secrets put. Share only the returned sage://secrets/ reference; it grants no access."
const Rejection = "Possible credential detected. " + Guidance

var credential = regexp.MustCompile("(?i)-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----|\\bBearer\\s+[a-z0-9._~+/=-]{12,}|\\b(?:gh[pousr]_[a-z0-9]{30,}|github_pat_[a-z0-9_]{30,}|sk-[a-z0-9_-]{24,})")

const field = "(?:password|passwd|passphrase|api[ _-]?key|access[ _-]?token|client[ _-]?secret|token)"

var fieldName = regexp.MustCompile("(?i)^" + field + "$")
var assignment = regexp.MustCompile("(?i)(?:^|[^a-z0-9])" + field + "[\"']?\\s*[:=]\\s*[\"']?([^\\s\"',;}]+)")
var reference = regexp.MustCompile("^sage://secrets/[0-9a-f]{32}[.?!]?$")

func Contains(s string) bool {
	if credential.MatchString(s) {
		return true
	}
	for _, m := range assignment.FindAllStringSubmatch(s, -1) {
		if !reference.MatchString(m[1]) {
			return true
		}
	}
	return false
}

// Inspect decoded arguments, including nested task and message payloads.
func InArguments(input any) bool {
	switch x := input.(type) {
	case string:
		return Contains(x)
	case []any:
		for _, v := range x {
			if InArguments(v) {
				return true
			}
		}
	case map[string]any:
		for k, v := range x {
			if s, ok := v.(string); ok && fieldName.MatchString(k) && !reference.MatchString(s) && s != "" {
				return true
			}
			if InArguments(v) {
				return true
			}
		}
	}
	return false
}
