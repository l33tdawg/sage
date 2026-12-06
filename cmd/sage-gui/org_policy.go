package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
)

// runOrgPolicy dispatches `sage-gui org-policy <status|ack>`.
func runOrgPolicy() error {
	if len(os.Args) < 3 {
		return fmt.Errorf("usage: sage-gui org-policy <status|ack> [args]")
	}
	switch os.Args[2] {
	case "status":
		return runOrgPolicyStatus(os.Args[3:])
	case "ack":
		return runOrgPolicyAck(os.Args[3:])
	case "help", "--help", "-h":
		printOrgPolicyUsage()
		return nil
	default:
		return fmt.Errorf("unknown subcommand: %s", os.Args[2])
	}
}

func printOrgPolicyUsage() {
	fmt.Println(`Inspect one accepted org policy and resolve persistent equivocation.

Usage:
  sage-gui org-policy status --org <org-id>
  sage-gui org-policy ack --org <org-id> --digest <conflict-sha256>
      [--resolution acknowledged|dismissed] [--note <text>] [--expected-revision N]

The acknowledgement is compare-and-set bound to the exact conflict digest and
operator revision. Dismissal preserves the notice and requires --note.`)
}

func orgPolicyPath(orgID string) string {
	return "/v1/org/" + url.PathEscape(orgID) + "/policy"
}

func runOrgPolicyStatus(args []string) error {
	flags, positional, helped, err := parseOrgTokenFlags("status", args, "org")
	if err != nil {
		return err
	}
	if helped {
		printOrgPolicyUsage()
		return nil
	}
	if len(positional) > 0 {
		return fmt.Errorf("unexpected argument %q for 'org-policy status'", positional[0])
	}
	if strings.TrimSpace(flags["org"]) == "" {
		return fmt.Errorf("--org is required; run 'sage-gui org-policy --help'")
	}
	resp, err := mcpTokenAPICall(http.MethodGet, orgPolicyPath(flags["org"]), nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("org policy status failed (HTTP %d): %s", resp.StatusCode, string(body))
	}
	var payload any
	if unmarshalErr := json.Unmarshal(body, &payload); unmarshalErr != nil {
		return fmt.Errorf("parse org policy status: %w", unmarshalErr)
	}
	formatted, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return fmt.Errorf("format org policy status: %w", err)
	}
	fmt.Println(string(formatted))
	return nil
}

func runOrgPolicyAck(args []string) error {
	flags, positional, helped, err := parseOrgTokenFlags(
		"ack", args, "org", "digest", "resolution", "note", "expected-revision",
	)
	if err != nil {
		return err
	}
	if helped {
		printOrgPolicyUsage()
		return nil
	}
	if len(positional) > 0 {
		return fmt.Errorf("unexpected argument %q for 'org-policy ack'", positional[0])
	}
	for _, required := range []string{"org", "digest"} {
		if strings.TrimSpace(flags[required]) == "" {
			return fmt.Errorf("--%s is required; run 'sage-gui org-policy --help'", required)
		}
	}
	digestBytes, err := hex.DecodeString(flags["digest"])
	if err != nil || len(digestBytes) != 32 ||
		hex.EncodeToString(digestBytes) != flags["digest"] {
		return fmt.Errorf("--digest must be a canonical lowercase SHA-256 digest")
	}
	resolution := flags["resolution"]
	if resolution == "" {
		resolution = "acknowledged"
	}
	if resolution != "acknowledged" && resolution != "dismissed" {
		return fmt.Errorf("--resolution must be acknowledged or dismissed")
	}
	expectedRevision := int64(0)
	if raw := flags["expected-revision"]; raw != "" {
		expectedRevision, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || expectedRevision < 0 {
			return fmt.Errorf("--expected-revision must be a non-negative integer")
		}
	}
	body, _ := json.Marshal(map[string]any{
		"conflict_digest":   flags["digest"],
		"resolution":        resolution,
		"note":              flags["note"],
		"expected_revision": expectedRevision,
	})
	resp, err := mcpTokenAPICall(
		http.MethodPost,
		orgPolicyPath(flags["org"])+"/equivocation/ack",
		body,
	)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("org policy equivocation acknowledgement failed (HTTP %d): %s", resp.StatusCode, string(respBody))
	}
	var out struct {
		Acknowledgement struct {
			ConflictDigest string `json:"conflict_digest"`
			Resolution     string `json:"resolution"`
			RevisionID     uint64 `json:"revision_id"`
			AcknowledgedBy string `json:"acknowledged_by"`
		} `json:"acknowledgement"`
	}
	if err := json.Unmarshal(respBody, &out); err != nil {
		return fmt.Errorf("parse acknowledgement: %w", err)
	}
	fmt.Printf("Org equivocation %s.\n", out.Acknowledgement.Resolution)
	fmt.Printf("  Org:         %s\n", flags["org"])
	fmt.Printf("  Conflict:    %s\n", out.Acknowledgement.ConflictDigest)
	fmt.Printf("  Revision ID: %d\n", out.Acknowledgement.RevisionID)
	fmt.Printf("  Operator:    %s\n", out.Acknowledgement.AcknowledgedBy)
	return nil
}
