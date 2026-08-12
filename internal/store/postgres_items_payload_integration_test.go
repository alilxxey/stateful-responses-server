//go:build integration

// See postgres_integration_test.go's package doc comment: every test below
// goes through a real Postgres via testpg.Open, for the same reason.
package store_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/ids"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/sqlcgen"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
)

// TestItemPayloadRoundTripIsByteIdenticalThroughRealStore is the proof a
// unit test cannot stand in for: internal/translate's own round-trip tests
// (storage_test.go) prove Item<->StoredItem conversion is byte-identical in
// Go, entirely without touching a database, so they cannot see what a real
// column does to those bytes. This test is what would have caught items.
// payload being declared jsonb: jsonb parses into a binary tree and always
// reserializes canonically on the way back out, which reorders keys, keeps
// only the last of a duplicate key, and rewrites whitespace, even though
// every byte survived translate.ToStored/FromStored perfectly. The fixture
// below carries all three of those, plus an integer past float64's exact
// range, in one payload:
//   - keys out of alphabetical order ("type" before "call_id")
//   - a duplicate key ("dup" twice, with different values)
//   - whitespace no formatter would produce on its own (extra spaces, a
//     literal tab, a newline)
//   - an integer (9007199254740993) one past 2^53, the point where a
//     float64 round trip silently changes a number's value
//
// It goes through store.AppendItems and store.GetItem, the same path a
// request handler uses, rather than constructing a store.Item by hand and
// comparing struct fields: only the full path proves the column, not just
// the Go-side conversion feeding it.
func TestItemPayloadRoundTripIsByteIdenticalThroughRealStore(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-payload-fidelity"

	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner})

	payload := []byte("{\"type\":  \"x\",\n\t\"call_id\":\"c\",\"count\": 1.50,\"big\":9007199254740993,\"dup\":1,\"dup\":2}")
	itemID := ids.Mint(ids.PrefixMessage)
	mustAppendItems(t, ctx, s, []store.Item{
		{ID: itemID, ResponseID: resp.ID, OwnerID: owner, Origin: store.OriginOutput, Seq: 0, Type: "message", Payload: payload},
	})

	got, err := s.GetItem(ctx, owner, itemID)
	if err != nil {
		t.Fatalf("GetItem: %v", err)
	}
	if !bytes.Equal(got.Payload, payload) {
		t.Fatalf("payload round trip through the real store mismatch:\n got  %s\n want %s", got.Payload, payload)
	}
}

// TestItemsPayloadColumnRejectsNonJSONBytes pins the fact
// internal/translate/storage_test.go's FromStored tests rely on but cannot
// verify themselves, being IO-free: that a row's payload column can only
// ever hold syntactically valid JSON, because Postgres's json type (like
// jsonb before it) validates its input at write time and refuses anything
// else. FromStored's fallback for bytes that are not JSON at all exists for
// a row a future, incompatible version of this service wrote, not for one
// this schema's own INSERT could ever produce; this test is what would
// catch that stopping being true, for instance if the column were ever
// changed to text or bytea instead.
func TestItemsPayloadColumnRejectsNonJSONBytes(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-payload-validation"

	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner})

	// No explicit ::json cast on the parameter: casting it here would make
	// the insert fail because of that cast, proving nothing about the
	// column itself. Leaving the parameter untyped lets Postgres infer its
	// type from payload's own declared column type, the same way an
	// ordinary application INSERT would, so a pass here is actually about
	// the schema and not about this statement's own wording.
	_, err := db.Pool.Exec(ctx,
		`insert into items (id, response_id, owner_id, origin, seq, type, payload) values ($1, $2, $3, $4, $5, $6, $7)`,
		"item-non-json-payload", resp.ID, owner, int16(store.OriginOutput), int32(0), "message", "not json",
	)
	if err == nil {
		t.Fatal("insert with a non-JSON payload succeeded, want the json column to reject it")
	}
}

// TestInsertItemSingularPathDoesNotInheritBatchWhitespaceBug confirms,
// rather than merely asserts, a claim about dead code: InsertItem (the
// row-at-a-time insert generated from queries/items.sql's "-- name:
// InsertItem :exec"; nothing in this codebase calls it, see
// postgres_items.go, whose only write path is the batch AppendItems) passes
// Payload as one ordinary pgx query parameter, never as a field nested
// inside a larger Go value that goes through encoding/json.Marshal. The
// batch encoder's whitespace bug (see marshalItemBatch's own doc comment)
// came specifically from Payload being such a nested field, compacted by
// encoding/json before ever reaching pgx; InsertItem has no such step
// between the caller's bytes and the wire, so it could never have inherited
// that bug even before marshalItemBatch was fixed. Exercises
// sqlcgen.Queries.InsertItem directly, since nothing at the store.ItemStore
// level wraps it - the same way TestWalkResponseChainTerminatesOnCycleAndTruncatesAtMaxDepth
// in postgres_integration_test.go reaches past a missing wrapper to test a
// raw generated query.
func TestInsertItemSingularPathDoesNotInheritBatchWhitespaceBug(t *testing.T) {
	db := testpg.Open(t)
	ctx := context.Background()
	s := db.Store
	const owner = "owner-insertitem-fidelity"

	resp := mustCreateResponse(t, ctx, s, store.NewResponse{OwnerID: owner})

	payload := []byte("{\"type\":  \"x\",\n\t\"call_id\":\"c\",\"count\": 1.50,\"big\":9007199254740993,\"dup\":1,\"dup\":2}")
	itemID := ids.Mint(ids.PrefixMessage)

	rawQ := sqlcgen.New(db.Pool)
	if err := rawQ.InsertItem(ctx, sqlcgen.InsertItemParams{
		ID:         itemID,
		ResponseID: resp.ID,
		OwnerID:    owner,
		Origin:     int16(store.OriginOutput),
		Seq:        0,
		Type:       "message",
		Payload:    payload,
	}); err != nil {
		t.Fatalf("InsertItem: %v", err)
	}

	got, err := s.GetItem(ctx, owner, itemID)
	if err != nil {
		t.Fatalf("GetItem: %v", err)
	}
	if !bytes.Equal(got.Payload, payload) {
		t.Fatalf("InsertItem payload round trip mismatch:\n got  %s\n want %s", got.Payload, payload)
	}
}
