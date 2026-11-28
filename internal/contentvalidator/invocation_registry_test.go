package contentvalidator

import (
	"errors"
	"github.com/l33tdawg/sage/internal/memory"
	"testing"
)

func TestInvocationRegistryPreservesLegacyAndBindsFacts(t *testing.T) {
	r := NewContentValidatorRegistry()
	legacyCalls, newCalls := 0, 0
	r.RegisterContentValidator("blue-observation", "event", func(*memory.MemoryRecord) error { legacyCalls++; return errors.New("historical rejection") })
	if err := r.RegisterInvocationValidator("blue-observation", "event", "blue-observation-producer", 31, func(_ *memory.MemoryRecord, e InvocationAuthorityEvidence) error { newCalls++; return nil }); err != nil {
		t.Fatal(err)
	}
	i := proposalInvocation()
	rec := &memory.MemoryRecord{SubmittingAgent: i.Subject, DomainTag: i.Domain}
	if rejected, reason := r.Validate(i.Domain, "event", rec); !rejected || reason != "historical rejection" || legacyCalls != 1 || newCalls != 0 {
		t.Fatal("legacy changed")
	}
	e := InvocationAuthorityEvidence{Invocation: i}
	if rejected, _ := r.ValidateWithInvocation(i.Domain, "event", rec, e); rejected || newCalls != 1 {
		t.Fatal("valid facts refused")
	}
	e.Invocation.RequestedDesignationDomain = "other"
	if rejected, _ := r.ValidateWithInvocation(i.Domain, "event", rec, e); !rejected || newCalls != 1 {
		t.Fatal("cross designation callback")
	}
}

func TestInvocationRegistrationRejectsExistingForkOrMissingLegacy(t *testing.T) {
	r := NewContentValidatorRegistry()
	v := func(*memory.MemoryRecord, InvocationAuthorityEvidence) error { return nil }
	if r.RegisterInvocationValidator("d", "c", "marker", 31, v) == nil {
		t.Fatal("missing legacy")
	}
	r.RegisterContentValidator("d", "c", func(*memory.MemoryRecord) error { return nil })
	for _, version := range []uint64{0, 7, 23, 29, 30} {
		if r.RegisterInvocationValidator("d", "c", "marker", version, v) == nil {
			t.Fatal("existing fork reused")
		}
	}
	if err := r.RegisterInvocationValidator("d", "c", "marker", 31, v); err != nil {
		t.Fatal(err)
	}
	if r.RegisterInvocationValidator("d", "c", "marker", 32, v) == nil {
		t.Fatal("duplicate accepted")
	}
}
