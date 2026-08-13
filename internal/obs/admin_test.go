package obs

import (
	"context"
	"testing"
)

func TestReadinessHasCheckReportsUnregisteredNameAsAbsent(t *testing.T) {
	r := NewReadiness()
	if r.HasCheck("auth") {
		t.Fatal("HasCheck(\"auth\") = true before AddCheck was ever called, want false")
	}
}

func TestReadinessHasCheckReportsRegisteredNameAsPresent(t *testing.T) {
	r := NewReadiness()
	r.AddCheck("auth", func(context.Context) error { return nil })
	if !r.HasCheck("auth") {
		t.Fatal("HasCheck(\"auth\") = false after AddCheck(\"auth\", ...), want true")
	}
}

// TestReadinessHasCheckDoesNotConflateDistinctNames pins that HasCheck
// answers for the exact name asked, not merely "is anything registered at
// all": a check registered under one name must not make a different name
// report present too.
func TestReadinessHasCheckDoesNotConflateDistinctNames(t *testing.T) {
	r := NewReadiness()
	r.AddCheck("postgres", func(context.Context) error { return nil })
	if r.HasCheck("auth") {
		t.Fatal("HasCheck(\"auth\") = true with only \"postgres\" registered, want false")
	}
	if !r.HasCheck("postgres") {
		t.Fatal("HasCheck(\"postgres\") = false right after registering it, want true")
	}
}
