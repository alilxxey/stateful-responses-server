package translate

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestUnknownItemRoundTripsByteForByte(t *testing.T) {
	raw := []byte(`{"type":"mcp_call","id":"mcp_01ARZ3NDEKTSV4RRFFQ69G5FAV","server_label":"weather","name":"get_forecast","arguments":"{\"city\":\"nyc\"}","output":"{\"temp\":72}"}`)

	var item Item
	if err := json.Unmarshal(raw, &item); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}
	if item.Type != "mcp_call" {
		t.Fatalf("Type = %q, want %q", item.Type, "mcp_call")
	}
	if item.Message != nil || item.FunctionCall != nil || item.FunctionCallOutput != nil ||
		item.Reasoning != nil || item.Reference != nil {
		t.Fatalf("unmodelled item populated a typed variant: %+v", item)
	}
	if len(item.Unknown) == 0 {
		t.Fatal("Unknown is empty for an unmodelled item type")
	}

	got, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if !bytes.Equal(got, raw) {
		t.Fatalf("round trip mismatch:\n got  %s\n want %s", got, raw)
	}
}

func TestUnknownItemPreservedTypesRouteToUnknown(t *testing.T) {
	// Accepted and preserved but never emitted from a typed struct: each
	// must land in Unknown, not silently be dropped or coerced into one of
	// the five modelled kinds.
	types := []string{
		"custom_tool_call",
		"custom_tool_call_output",
		"mcp_call",
		"mcp_list_tools",
		"mcp_approval_request",
		"mcp_approval_response",
	}
	for _, typ := range types {
		t.Run(typ, func(t *testing.T) {
			raw := []byte(`{"type":"` + typ + `","id":"x_1"}`)
			var item Item
			if err := json.Unmarshal(raw, &item); err != nil {
				t.Fatalf("Unmarshal(%s): unexpected error: %v", typ, err)
			}
			if item.Type != typ {
				t.Errorf("Type = %q, want %q", item.Type, typ)
			}
			if item.Unknown == nil {
				t.Errorf("%s: Unknown not populated", typ)
			}
			if item.Message != nil || item.FunctionCall != nil || item.FunctionCallOutput != nil ||
				item.Reasoning != nil || item.Reference != nil {
				t.Errorf("%s: routed into a typed variant instead of Unknown", typ)
			}
		})
	}
}

func TestUnknownItemNeverErrors(t *testing.T) {
	cases := []string{
		`{"type":"totally_novel_future_type","foo":"bar"}`,
		`{"foo":"bar"}`,
		`{}`,
	}
	for _, raw := range cases {
		var item Item
		if err := json.Unmarshal([]byte(raw), &item); err != nil {
			t.Errorf("Unmarshal(%s): unexpected error: %v", raw, err)
		}
	}
}

func TestUnknownItemWithNoTypeDefaultsLabel(t *testing.T) {
	var item Item
	if err := json.Unmarshal([]byte(`{"foo":"bar"}`), &item); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}
	if item.Type != unknownTypeLabel {
		t.Fatalf("Type = %q, want %q", item.Type, unknownTypeLabel)
	}
}

func TestItemReferenceBareObjectWithoutTypeField(t *testing.T) {
	var item Item
	const wantID = "msg_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	if err := json.Unmarshal([]byte(`{"id":"`+wantID+`"}`), &item); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}
	if item.Reference == nil {
		t.Fatalf("bare {id} object did not route to ItemReference: %+v", item)
	}
	if item.Reference.ID != wantID {
		t.Errorf("Reference.ID = %q, want %q", item.Reference.ID, wantID)
	}
	if item.Type != ItemTypeItemReference {
		t.Errorf("Type = %q, want %q", item.Type, ItemTypeItemReference)
	}

	got, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}

	// A reviewer-caught survivor: asserting only that the type key is
	// present let ref.ID be silently zeroed in MarshalJSON and every test
	// still passed. The id is the whole point of a reference, so its VALUE
	// must survive the full round trip, not just the discriminator.
	var roundTripped struct {
		Type string `json:"type"`
		ID   string `json:"id"`
	}
	if err := json.Unmarshal(got, &roundTripped); err != nil {
		t.Fatalf("Unmarshal of marshalled output: unexpected error: %v", err)
	}
	if roundTripped.Type != ItemTypeItemReference {
		t.Errorf("marshalled type = %q, want %q", roundTripped.Type, ItemTypeItemReference)
	}
	if roundTripped.ID != wantID {
		t.Fatalf("marshalled id = %q, want %q: a client that spliced in an earlier turn by id would silently lose it", roundTripped.ID, wantID)
	}
}

func TestMessageItemIncomingIDRoundTrips(t *testing.T) {
	const wantID = "msg_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	raw := []byte(`{"type":"message","id":"` + wantID + `","role":"user","content":[{"type":"input_text","text":"hi"}]}`)

	var item Item
	if err := json.Unmarshal(raw, &item); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}
	if item.Message == nil {
		t.Fatalf("did not route to MessageItem: %+v", item)
	}
	// A reviewer-caught survivor: nothing asserted that an incoming id
	// survives UnmarshalJSON. A client resending a message it already has an
	// id for relies on this for id-based lookup and dedup.
	if item.Message.ID != wantID {
		t.Fatalf("Message.ID = %q, want %q (an incoming id must survive unmarshal)", item.Message.ID, wantID)
	}
	if item.ID() != wantID {
		t.Fatalf("ID() = %q, want %q", item.ID(), wantID)
	}

	got, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	var roundTripped struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(got, &roundTripped); err != nil {
		t.Fatalf("Unmarshal of marshalled output: unexpected error: %v", err)
	}
	if roundTripped.ID != wantID {
		t.Fatalf("marshalled id = %q, want %q", roundTripped.ID, wantID)
	}
}

func TestMessageItemLooseFormStringContent(t *testing.T) {
	tests := []struct {
		name     string
		raw      string
		wantPart string
	}{
		{"user string content is input_text", `{"role":"user","content":"hi"}`, PartTypeInputText},
		{"assistant string content is output_text", `{"role":"assistant","content":"hi"}`, PartTypeOutputText},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var item Item
			if err := json.Unmarshal([]byte(tc.raw), &item); err != nil {
				t.Fatalf("Unmarshal: unexpected error: %v", err)
			}
			if item.Message == nil {
				t.Fatalf("loose EasyInputMessage form did not route to MessageItem: %+v", item)
			}
			if len(item.Message.Content) != 1 || item.Message.Content[0].Type != tc.wantPart {
				t.Fatalf("Content = %+v, want one part of type %q", item.Message.Content, tc.wantPart)
			}
			if item.Message.Content[0].Text != "hi" {
				t.Errorf("Text = %q, want %q", item.Message.Content[0].Text, "hi")
			}
		})
	}
}

func TestMessageItemStrictFormArrayContent(t *testing.T) {
	raw := `{"type":"message","id":"msg_1","role":"user","content":[{"type":"input_text","text":"hi"}]}`
	var item Item
	if err := json.Unmarshal([]byte(raw), &item); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}
	if item.Message == nil {
		t.Fatalf("strict message did not route to MessageItem: %+v", item)
	}
	if len(item.Message.Content) != 1 || item.Message.Content[0].Type != PartTypeInputText {
		t.Fatalf("Content = %+v", item.Message.Content)
	}
}

// TestContentPartRejectsNonTextTypes covers ContentPart.UnmarshalJSON
// directly, independent of anything Item or MessageItem does around it:
// every type outside {input_text, output_text, refusal} must error with
// ErrUnsupportedContentPart, naming the offending type, rather than
// silently reducing to {type, text} the way this struct's plain fields
// would otherwise allow.
func TestContentPartRejectsNonTextTypes(t *testing.T) {
	types := []string{"input_image", "input_file", "input_audio", "made_up_part_type"}
	for _, typ := range types {
		t.Run(typ, func(t *testing.T) {
			raw := `{"type":"` + typ + `","image_url":"https://example.com/x.png","detail":"high"}`
			var part ContentPart
			err := json.Unmarshal([]byte(raw), &part)
			if err == nil {
				t.Fatalf("Unmarshal(%s): expected an error, got part=%+v", typ, part)
			}
			if !errors.Is(err, ErrUnsupportedContentPart) {
				t.Fatalf("Unmarshal(%s): error = %v, want it to wrap ErrUnsupportedContentPart", typ, err)
			}
			var unsupported *UnsupportedContentPartError
			if !errors.As(err, &unsupported) {
				t.Fatalf("Unmarshal(%s): error = %v, want an *UnsupportedContentPartError", typ, err)
			}
			if unsupported.PartType != typ {
				t.Fatalf("UnsupportedContentPartError.PartType = %q, want %q", unsupported.PartType, typ)
			}
		})
	}
}

// TestContentPartAcceptsEverySupportedType is the positive control for
// TestContentPartRejectsNonTextTypes: every type this build actually
// renders and reads back must still decode cleanly.
func TestContentPartAcceptsEverySupportedType(t *testing.T) {
	for _, typ := range []string{PartTypeInputText, PartTypeOutputText, PartTypeRefusal} {
		t.Run(typ, func(t *testing.T) {
			raw := `{"type":"` + typ + `","text":"hi","refusal":"no"}`
			var part ContentPart
			if err := json.Unmarshal([]byte(raw), &part); err != nil {
				t.Fatalf("Unmarshal(%s): unexpected error: %v", typ, err)
			}
			if part.Type != typ {
				t.Fatalf("Type = %q, want %q", part.Type, typ)
			}
		})
	}
}

// TestParseInputPropagatesUnsupportedContentPartFromTopLevelObject covers
// the '{' branch of ParseInput (a single item sent unwrapped, not inside an
// array): a non-text content part inside it must surface
// ErrUnsupportedContentPart to the caller, exactly as the array branch
// does, rather than being swallowed the way a merely-unrecognised object
// would be.
func TestParseInputPropagatesUnsupportedContentPartFromTopLevelObject(t *testing.T) {
	raw := `{"role":"user","content":[{"type":"input_image","image_url":"https://example.com/x.png"}]}`
	_, err := ParseInput(json.RawMessage(raw), ParseOptions{})
	if err == nil {
		t.Fatal("ParseInput: expected an error for a non-text content part, got nil")
	}
	if !errors.Is(err, ErrUnsupportedContentPart) {
		t.Fatalf("ParseInput: error = %v, want it to wrap ErrUnsupportedContentPart", err)
	}
}

// TestParseInputPropagatesUnsupportedContentPartFromArrayEntry is the same
// property through the array branch: a non-text content part inside one
// array entry must abort the whole ParseInput call with
// ErrUnsupportedContentPart, never degrade to Item{Type: unknownTypeLabel}
// the way a merely-unrecognised object entry does (see parseInputItem's own
// doc comment on why the two must not be conflated).
func TestParseInputPropagatesUnsupportedContentPartFromArrayEntry(t *testing.T) {
	raw := `[{"role":"user","content":"hi"},` +
		`{"role":"user","content":[{"type":"input_image","image_url":"https://example.com/x.png"}]}]`
	items, err := ParseInput(json.RawMessage(raw), ParseOptions{})
	if err == nil {
		t.Fatalf("ParseInput: expected an error for a non-text content part, got items=%+v", items)
	}
	if !errors.Is(err, ErrUnsupportedContentPart) {
		t.Fatalf("ParseInput: error = %v, want it to wrap ErrUnsupportedContentPart", err)
	}
}

func TestMessageContentForcedNonNilOnMarshal(t *testing.T) {
	item := Item{Type: ItemTypeMessage, Message: &MessageItem{ID: "msg_1", Role: ChatRoleUser}}
	got, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if !strings.Contains(string(got), `"content":[]`) {
		t.Fatalf("nil Content did not marshal as an empty array: %s", got)
	}
}

func TestReasoningSummaryForcedNonNilOnMarshal(t *testing.T) {
	item := Item{Type: ItemTypeReasoning, Reasoning: &ReasoningItem{ID: "rs_1"}}
	got, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if !strings.Contains(string(got), `"summary":[]`) {
		t.Fatalf("nil Summary did not marshal as an empty array: %s", got)
	}
}

// TestReasoningEncryptedContentOmittedWhenNil pins the ordinary case: a
// reasoning item nobody sealed must carry no encrypted_content key at all
// on the wire, not an explicit null a client would have to check for
// separately from "not present".
func TestReasoningEncryptedContentOmittedWhenNil(t *testing.T) {
	item := Item{Type: ItemTypeReasoning, Reasoning: &ReasoningItem{ID: "rs_1"}}
	got, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if strings.Contains(string(got), "encrypted_content") {
		t.Fatalf("unsealed reasoning item carries encrypted_content: %s", got)
	}
}

// TestReasoningEncryptedContentRoundTrips proves the field carries its own
// exact string value through both directions of JSON, not merely that the
// key is present: a token round trip that silently mangled even one
// character would produce a blob internal/sealed.Open correctly refuses,
// indistinguishable from a genuine tamper.
func TestReasoningEncryptedContentRoundTrips(t *testing.T) {
	token := "k1.AbCdEf-_0123"
	item := Item{Type: ItemTypeReasoning, Reasoning: &ReasoningItem{
		ID: "rs_1", Summary: []SummaryPart{}, EncryptedContent: &token,
	}}
	got, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if !strings.Contains(string(got), `"encrypted_content":"`+token+`"`) {
		t.Fatalf("marshalled item missing exact encrypted_content value: %s", got)
	}

	var back Item
	if err := json.Unmarshal(got, &back); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if back.Reasoning == nil || back.Reasoning.EncryptedContent == nil {
		t.Fatalf("round trip lost EncryptedContent: %+v", back.Reasoning)
	}
	if *back.Reasoning.EncryptedContent != token {
		t.Fatalf("EncryptedContent = %q, want %q", *back.Reasoning.EncryptedContent, token)
	}
}

// TestReasoningEncryptedContentAndContentCoexistOnTheWire proves sealing is
// additive at the type level: this layer imposes no rule that the two
// fields are mutually exclusive, since which combination is actually sent
// (encrypted_content alone once sealed and stripped, content alone when
// nothing was ever sealed) is a decision made above this package, not
// something the wire type itself should be able to prevent expressing.
func TestReasoningEncryptedContentAndContentCoexistOnTheWire(t *testing.T) {
	token := "k1.token"
	item := Item{Type: ItemTypeReasoning, Reasoning: &ReasoningItem{
		ID:               "rs_1",
		Summary:          []SummaryPart{},
		Content:          []ReasoningText{{Type: PartTypeReasoningText, Text: "raw thinking"}},
		EncryptedContent: &token,
	}}
	got, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	for _, want := range []string{`"content":[{"type":"reasoning_text","text":"raw thinking"}]`, `"encrypted_content":"k1.token"`} {
		if !strings.Contains(string(got), want) {
			t.Fatalf("marshalled item missing %s: %s", want, got)
		}
	}
}

func TestOutputTextAlwaysCarriesAnnotations(t *testing.T) {
	part := NewOutputText("hello")
	got, err := json.Marshal(part)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if !strings.Contains(string(got), `"annotations":[]`) {
		t.Fatalf("output_text part missing empty annotations array: %s", got)
	}
}

func TestOutputTextInputTextCarriesNoAnnotationsField(t *testing.T) {
	part := NewInputText("hello")
	got, err := json.Marshal(part)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if strings.Contains(string(got), "annotations") {
		t.Fatalf("input_text part grew an annotations field: %s", got)
	}
}

func TestIDAndCallIDReadThroughVariants(t *testing.T) {
	tests := []struct {
		name       string
		item       Item
		wantID     string
		wantCallID string
	}{
		{"message", Item{Message: &MessageItem{ID: "msg_1"}}, "msg_1", ""},
		{"function_call", Item{FunctionCall: &FunctionCallItem{ID: "fc_1", CallID: "call_1"}}, "fc_1", "call_1"},
		{"function_call_output", Item{FunctionCallOutput: &FunctionCallOutputItem{ID: "fco_1", CallID: "call_1"}}, "fco_1", "call_1"},
		{"reasoning", Item{Reasoning: &ReasoningItem{ID: "rs_1"}}, "rs_1", ""},
		{"item_reference", Item{Reference: &ItemReference{ID: "msg_1"}}, "msg_1", ""},
		{"unknown", Item{Unknown: json.RawMessage(`{"type":"mcp_call"}`)}, "", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.item.ID(); got != tc.wantID {
				t.Errorf("ID() = %q, want %q", got, tc.wantID)
			}
			if got := tc.item.CallID(); got != tc.wantCallID {
				t.Errorf("CallID() = %q, want %q", got, tc.wantCallID)
			}
		})
	}
}

func TestSetIDStampsWhicheverVariantIsSet(t *testing.T) {
	tests := []struct {
		name string
		item Item
	}{
		{"message", Item{Message: &MessageItem{}}},
		{"function_call", Item{FunctionCall: &FunctionCallItem{}}},
		{"function_call_output", Item{FunctionCallOutput: &FunctionCallOutputItem{}}},
		{"reasoning", Item{Reasoning: &ReasoningItem{}}},
		{"item_reference", Item{Reference: &ItemReference{}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			item := tc.item
			if applied := item.SetID("stamped_1"); !applied {
				t.Fatalf("SetID reported false for a modelled variant: %+v", item)
			}
			if got := item.ID(); got != "stamped_1" {
				t.Errorf("ID() after SetID = %q, want %q", got, "stamped_1")
			}
		})
	}
}

func TestSetIDIsNoOpForUnknownItems(t *testing.T) {
	raw := []byte(`{"type":"mcp_call","id":"mcp_1","name":"weather"}`)
	item := Item{Type: "mcp_call", Unknown: append(json.RawMessage(nil), raw...)}

	// The bool return is the signal a caller must not ignore: silence alone
	// (no error, no panic) previously let a persistence caller believe an
	// Unknown item had been given an id when it had not.
	if applied := item.SetID("stamped_1"); applied {
		t.Fatal("SetID reported true for an Unknown item, which it must never mutate")
	}

	got, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if !bytes.Equal(got, raw) {
		t.Fatalf("SetID mutated an Unknown item's bytes:\n got  %s\n want %s", got, raw)
	}
}

func TestFunctionCallRoundTrip(t *testing.T) {
	call := []byte(`{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{\"q\":\"x\"}","status":"completed"}`)
	var item Item
	if err := json.Unmarshal(call, &item); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}
	if item.FunctionCall == nil {
		t.Fatalf("did not route to FunctionCallItem: %+v", item)
	}
	if item.CallID() != "call_1" {
		t.Errorf("CallID() = %q", item.CallID())
	}
	got, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if string(got) != string(call) {
		t.Fatalf("round trip mismatch:\n got  %s\n want %s", got, call)
	}
}

func TestFunctionCallOutputRoundTrip(t *testing.T) {
	out := []byte(`{"type":"function_call_output","call_id":"call_1","output":"42"}`)
	var item Item
	if err := json.Unmarshal(out, &item); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}
	if item.FunctionCallOutput == nil {
		t.Fatalf("did not route to FunctionCallOutputItem: %+v", item)
	}
	if item.CallID() != "call_1" {
		t.Errorf("CallID() = %q", item.CallID())
	}
	got, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if string(got) != string(out) {
		t.Fatalf("round trip mismatch:\n got  %s\n want %s", got, out)
	}
}

func TestItemMarshalZeroValueErrors(t *testing.T) {
	var item Item
	if _, err := json.Marshal(item); err == nil {
		t.Fatal("Marshal of an Item with no variant set should error, not silently emit null")
	}
}
