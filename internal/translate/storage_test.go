package translate

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/store"
)

// strPtr is a tiny helper so table rows below can write a literal instead of
// a two-line var-and-address dance.
func strPtr(s string) *string { return &s }

// wantPtrEqual compares two *string columns by value, distinguishing "column
// is nil" from "column holds the empty string" the same way the pointer
// fields themselves do: a test that only checked *got == *want would panic
// on a nil the code under test forgot to set, and a bug that swapped the
// role and call_id assignments for two different item kinds would make that
// panic look like a crash instead of the wrong-column bug it is.
func wantPtrEqual(t *testing.T, label string, got, want *string) {
	t.Helper()
	switch {
	case got == nil && want == nil:
		return
	case got == nil || want == nil:
		t.Fatalf("%s: nilness mismatch: got %v, want %v", label, ptrDebug(got), ptrDebug(want))
	case *got != *want:
		t.Fatalf("%s: got %q, want %q", label, *got, *want)
	}
}

func ptrDebug(p *string) string {
	if p == nil {
		return "<nil>"
	}
	return "&" + *p
}

// TestStoredItemColumnsMirrorStoreItemTypes pins the claim storage.go's own
// doc comments make about store.go: that Role and CallID are *string
// because the two store.Item columns they feed are themselves *string
// (nullable). This package never imports internal/store from a non-test
// file (see accumulator.go's originOutput for the same leaf-package
// technique used here), so the claim is pinned against the real struct
// from a test rather than trusted by inspection, per the CROSS-FILE
// JUSTIFICATIONS rule in accumulator.go. Should store.Item's shape change
// underneath this, ToStored's output would stop being assignable straight
// into a store.Item field for field, and this test is what would catch it.
func TestStoredItemColumnsMirrorStoreItemTypes(t *testing.T) {
	storedT := reflect.TypeOf(StoredItem{})
	storeT := reflect.TypeOf(store.Item{})

	for _, name := range []string{"Type", "Role", "CallID"} {
		sf, ok := storedT.FieldByName(name)
		if !ok {
			t.Fatalf("StoredItem has no field %s", name)
		}
		of, ok := storeT.FieldByName(name)
		if !ok {
			t.Fatalf("store.Item has no field %s", name)
		}
		if sf.Type != of.Type {
			t.Errorf("StoredItem.%s is %s, store.Item.%s is %s: these must mirror", name, sf.Type, name, of.Type)
		}
	}
}

// TestStorageRoundTripByteIdentical is the full round trip: every item kind
// this layer both accepts and emits, plus one it does not model, converted
// to the storage tuple and back, checked for the exact columns a query
// would filter on and for byte equality with the original wire bytes rather
// than structural equality with a re-parsed copy.
//
// The unknown fixture's keys are deliberately out of alphabetical order and
// it carries a bare JSON number (1.50) that a generic map[string]interface{}
// round trip would reformat to 1.5 (float64 has no notion of a trailing
// zero) and whose key a map remarshal would also resort into alphabetical
// order. Either symptom would mean Payload went through something other
// than the stored bytes on the way back out.
func TestStorageRoundTripByteIdentical(t *testing.T) {
	tests := []struct {
		name       string
		raw        string
		wantType   string
		wantRole   *string
		wantCallID *string
		checkItem  func(t *testing.T, item Item)
	}{
		{
			name:       "message",
			raw:        `{"type":"message","id":"msg_1","role":"user","status":"completed","content":[{"type":"input_text","text":"hi"}]}`,
			wantType:   ItemTypeMessage,
			wantRole:   strPtr("user"),
			wantCallID: nil,
			checkItem: func(t *testing.T, item Item) {
				if item.Message == nil {
					t.Fatal("fixture did not route to MessageItem")
				}
			},
		},
		{
			name:       "function_call",
			raw:        `{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{\"q\":\"x\"}","status":"completed"}`,
			wantType:   ItemTypeFunctionCall,
			wantRole:   nil,
			wantCallID: strPtr("call_1"),
			checkItem: func(t *testing.T, item Item) {
				if item.FunctionCall == nil {
					t.Fatal("fixture did not route to FunctionCallItem")
				}
			},
		},
		{
			name:       "function_call_output",
			raw:        `{"type":"function_call_output","call_id":"call_1","output":"42"}`,
			wantType:   ItemTypeFunctionCallOutput,
			wantRole:   nil,
			wantCallID: strPtr("call_1"),
			checkItem: func(t *testing.T, item Item) {
				if item.FunctionCallOutput == nil {
					t.Fatal("fixture did not route to FunctionCallOutputItem")
				}
			},
		},
		{
			name:       "reasoning",
			raw:        `{"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"think"}],"content":[{"type":"reasoning_text","text":"detail"}],"status":"completed"}`,
			wantType:   ItemTypeReasoning,
			wantRole:   nil,
			wantCallID: nil,
			checkItem: func(t *testing.T, item Item) {
				if item.Reasoning == nil {
					t.Fatal("fixture did not route to ReasoningItem")
				}
			},
		},
		{
			name:       "item_reference",
			raw:        `{"type":"item_reference","id":"msg_99"}`,
			wantType:   ItemTypeItemReference,
			wantRole:   nil,
			wantCallID: nil,
			checkItem: func(t *testing.T, item Item) {
				if item.Reference == nil {
					t.Fatal("fixture did not route to ItemReference")
				}
			},
		},
		{
			name:       "unknown mcp_call, unsorted keys, reformattable number",
			raw:        `{"score":1.50,"type":"mcp_call","id":"mcp_01ARZ3NDEKTSV4RRFFQ69G5FAV","server_label":"weather","name":"get_forecast","arguments":"{\"city\":\"nyc\"}","output":"{\"temp\":72}"}`,
			wantType:   "mcp_call",
			wantRole:   nil,
			wantCallID: nil,
			checkItem: func(t *testing.T, item Item) {
				if item.Message != nil || item.FunctionCall != nil || item.FunctionCallOutput != nil ||
					item.Reasoning != nil || item.Reference != nil {
					t.Fatal("fixture routed into a typed variant instead of Unknown")
				}
				if len(item.Unknown) == 0 {
					t.Fatal("fixture did not populate Unknown")
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte(tc.raw)

			var item Item
			if err := json.Unmarshal(raw, &item); err != nil {
				t.Fatalf("Unmarshal(raw): unexpected error: %v", err)
			}
			tc.checkItem(t, item)

			stored, err := ToStored(item)
			if err != nil {
				t.Fatalf("ToStored: unexpected error: %v", err)
			}
			if stored.Type != tc.wantType {
				t.Errorf("stored.Type = %q, want %q", stored.Type, tc.wantType)
			}
			wantPtrEqual(t, "stored.Role", stored.Role, tc.wantRole)
			wantPtrEqual(t, "stored.CallID", stored.CallID, tc.wantCallID)
			if !bytes.Equal(stored.Payload, raw) {
				t.Fatalf("stored.Payload mismatch:\n got  %s\n want %s", stored.Payload, raw)
			}

			got, err := FromStored(stored.Type, stored.Payload)
			if err != nil {
				t.Fatalf("FromStored: unexpected error: %v", err)
			}

			gotBytes, err := json.Marshal(got)
			if err != nil {
				t.Fatalf("Marshal of FromStored result: unexpected error: %v", err)
			}
			if !bytes.Equal(gotBytes, raw) {
				t.Fatalf("full round trip mismatch:\n got  %s\n want %s", gotBytes, raw)
			}
		})
	}
}

// TestToStoredDefaultsEmptyTypeToUnknownLabel exercises the one case
// UnmarshalJSON itself can never produce (it always fills unknownTypeLabel
// in for an empty type before an Item exists), so ToStored is the last line
// of defence against an Item built directly by a caller that left Type
// unset while still carrying an opaque payload.
func TestToStoredDefaultsEmptyTypeToUnknownLabel(t *testing.T) {
	item := Item{Type: "", Unknown: json.RawMessage(`{"foo":"bar"}`)}

	stored, err := ToStored(item)
	if err != nil {
		t.Fatalf("ToStored: unexpected error: %v", err)
	}
	if stored.Type != unknownTypeLabel {
		t.Fatalf("stored.Type = %q, want %q", stored.Type, unknownTypeLabel)
	}
	if stored.Role != nil {
		t.Fatalf("stored.Role = %v, want nil", ptrDebug(stored.Role))
	}
	if stored.CallID != nil {
		t.Fatalf("stored.CallID = %v, want nil", ptrDebug(stored.CallID))
	}
	if string(stored.Payload) != `{"foo":"bar"}` {
		t.Fatalf("stored.Payload = %s, want %s", stored.Payload, `{"foo":"bar"}`)
	}
}

// TestToStoredEmptyRoleOrCallIDLeavesColumnNil pins that a present-but-empty
// role or call id does not become a non-nil pointer to "". items_call_id_idx
// is a partial index on "call_id is not null", so a non-nil empty string
// would still occupy a slot in it for a value no real GetItemByCallID
// lookup can ever match; Role has no index today but is held to the same
// rule so its nilness keeps meaning the same thing CallID's does.
func TestToStoredEmptyRoleOrCallIDLeavesColumnNil(t *testing.T) {
	tests := []struct {
		name string
		item Item
	}{
		{"message with empty role", Item{Message: &MessageItem{ID: "msg_1", Role: ""}}},
		{"function_call with empty call_id", Item{FunctionCall: &FunctionCallItem{ID: "fc_1", CallID: ""}}},
		{"function_call_output with empty call_id", Item{FunctionCallOutput: &FunctionCallOutputItem{ID: "fco_1", CallID: ""}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stored, err := ToStored(tc.item)
			if err != nil {
				t.Fatalf("ToStored: unexpected error: %v", err)
			}
			if stored.Role != nil {
				t.Errorf("stored.Role = %v, want nil for an empty role", ptrDebug(stored.Role))
			}
			if stored.CallID != nil {
				t.Errorf("stored.CallID = %v, want nil for an empty call id", ptrDebug(stored.CallID))
			}
		})
	}
}

// TestToStoredErrorsWhenNoVariantAndNoUnknown pins that ToStored propagates
// Item.MarshalJSON's error for a zero-value Item rather than writing a row
// with an empty or null Payload a reader would then have to special-case.
func TestToStoredErrorsWhenNoVariantAndNoUnknown(t *testing.T) {
	if _, err := ToStored(Item{}); err == nil {
		t.Fatal("ToStored(Item{}) should error, not silently store an empty payload")
	}
}

// TestFromStoredNeverErrorsOnUnparseablePayload is the exact case named in
// the design: a row whose payload is not even JSON, for example one written
// by a future version of this service in a shape this build cannot parse.
// The read must survive it, using the row's own type column as the
// fallback item's type since the payload cannot supply one.
func TestFromStoredNeverErrorsOnUnparseablePayload(t *testing.T) {
	raw := json.RawMessage("not json")

	item, err := FromStored("message", raw)
	if err != nil {
		t.Fatalf("FromStored: unexpected error: %v", err)
	}
	if item.Type != "message" {
		t.Errorf("item.Type = %q, want %q", item.Type, "message")
	}
	if item.Message != nil {
		t.Error("item.Message populated from unparseable payload")
	}
	if string(item.Unknown) != "not json" {
		t.Errorf("item.Unknown = %q, want %q", item.Unknown, "not json")
	}
}

// TestFromStoredFallbackWithNonJSONBytesCannotBeReMarshalled pins a limit of
// the "never fails a read" guarantee: it covers the READ, not everything
// downstream of it (see FromStored's own doc comment, which states this
// same limit for anyone reading the exported API rather than this file).
// encoding/json validates and compacts whatever bytes a MarshalJSON
// implementation returns (see Item.MarshalJSON's Unknown case in
// types_items.go, which is out of this file's scope to change), so an Item
// whose Unknown holds bytes that are not JSON at all can be read back by
// FromStored without error, yet still fails a later json.Marshal of that
// same Item. This is a property of encoding/json's contract, not a bug this
// file introduces, and it is why the storage column FromStored reads is
// expected to already be validated JSON in every real deployment: the
// items.payload column is declared json (migrations/00001_core_schema.sql),
// and Postgres's json type, like jsonb before it, refuses to store a value
// that does not parse as JSON. This package cannot verify that against a
// real column itself (see the package doc comment: no IO), so it is pinned
// by TestItemsPayloadColumnRejectsNonJSONBytes in
// internal/store/postgres_items_payload_integration_test.go instead, per
// the CROSS-FILE JUSTIFICATIONS rule in accumulator.go. Genuinely non-JSON
// bytes reaching FromStored means that guarantee was bypassed somehow, for
// instance a row from a version of this service whose payload column was a
// different, unvalidated type.
func TestFromStoredFallbackWithNonJSONBytesCannotBeReMarshalled(t *testing.T) {
	item, err := FromStored("message", json.RawMessage("not json"))
	if err != nil {
		t.Fatalf("FromStored: unexpected error: %v", err)
	}
	if _, err := json.Marshal(item); err == nil {
		t.Fatal("Marshal of an item whose Unknown holds non-JSON bytes unexpectedly succeeded")
	}
}

// TestFromStoredEmptyItemTypeFallsBackToUnknownLabel covers the fallback
// path's own defaulting, independent of ToStored's: a caller that cannot
// even supply a type column (itemType == "") for an unparseable payload
// still gets a labelled item rather than one whose Type is silently empty.
func TestFromStoredEmptyItemTypeFallsBackToUnknownLabel(t *testing.T) {
	item, err := FromStored("", json.RawMessage("not json"))
	if err != nil {
		t.Fatalf("FromStored: unexpected error: %v", err)
	}
	if item.Type != unknownTypeLabel {
		t.Fatalf("item.Type = %q, want %q", item.Type, unknownTypeLabel)
	}
}

// TestFromStoredRecoversTypeFromPayloadRegardlessOfItemTypeArg pins that
// itemType is only ever a fallback label for a payload FromStored could not
// parse. A row whose payload parses fine must resolve its type from the
// payload's own type field the same way Item.UnmarshalJSON always does,
// not from whatever string the caller happened to pass in; otherwise a
// caller passing a stale or mismatched type column could silently steer a
// well-formed row into the wrong variant.
func TestFromStoredRecoversTypeFromPayloadRegardlessOfItemTypeArg(t *testing.T) {
	raw := json.RawMessage(`{"type":"reasoning","id":"rs_1","summary":[]}`)

	item, err := FromStored("totally_wrong_type", raw)
	if err != nil {
		t.Fatalf("FromStored: unexpected error: %v", err)
	}
	if item.Type != ItemTypeReasoning {
		t.Fatalf("item.Type = %q, want %q", item.Type, ItemTypeReasoning)
	}
	if item.Reasoning == nil {
		t.Fatal("well-formed payload did not route to ReasoningItem")
	}
}
