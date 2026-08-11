package translate

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestParseInputAcceptsEveryShape(t *testing.T) {
	tests := []struct {
		name  string
		raw   string
		check func(t *testing.T, items []Item)
	}{
		{
			name: "bare string becomes one user message",
			raw:  `"hello there"`,
			check: func(t *testing.T, items []Item) {
				if len(items) != 1 {
					t.Fatalf("len(items) = %d, want 1", len(items))
				}
				m := items[0].Message
				if m == nil {
					t.Fatalf("item did not route to a message: %+v", items[0])
				}
				if m.Role != ChatRoleUser {
					t.Errorf("Role = %q, want %q", m.Role, ChatRoleUser)
				}
				if len(m.Content) != 1 || m.Content[0].Type != PartTypeInputText || m.Content[0].Text != "hello there" {
					t.Errorf("Content = %+v, want one input_text part %q", m.Content, "hello there")
				}
			},
		},
		{
			// The loose EasyInputMessage shape, role only, no type field.
			// Rejecting it breaks the OpenAI SDK, the Vercel AI SDK and n8n.
			name: "loose message with user string content",
			raw:  `[{"role":"user","content":"hi"}]`,
			check: func(t *testing.T, items []Item) {
				if len(items) != 1 {
					t.Fatalf("len(items) = %d, want 1", len(items))
				}
				m := items[0].Message
				if m == nil {
					t.Fatalf("item did not route to a message: %+v", items[0])
				}
				if m.Role != ChatRoleUser {
					t.Errorf("Role = %q, want %q", m.Role, ChatRoleUser)
				}
				if len(m.Content) != 1 || m.Content[0].Type != PartTypeInputText || m.Content[0].Text != "hi" {
					t.Errorf("Content = %+v, want one input_text part %q", m.Content, "hi")
				}
			},
		},
		{
			// Same loose shape but with an assistant role: a client replaying
			// its own prior turn, not just posing a fresh question.
			name: "loose message with assistant string content",
			raw:  `[{"role":"assistant","content":"hi"}]`,
			check: func(t *testing.T, items []Item) {
				if len(items) != 1 {
					t.Fatalf("len(items) = %d, want 1", len(items))
				}
				m := items[0].Message
				if m == nil {
					t.Fatalf("item did not route to a message: %+v", items[0])
				}
				if m.Role != ChatRoleAssistant {
					t.Errorf("Role = %q, want %q", m.Role, ChatRoleAssistant)
				}
				if len(m.Content) != 1 || m.Content[0].Type != PartTypeOutputText || m.Content[0].Text != "hi" {
					t.Errorf("Content = %+v, want one output_text part %q", m.Content, "hi")
				}
			},
		},
		{
			name: "strict message with input_text parts",
			raw:  `[{"type":"message","id":"msg_1","role":"user","content":[{"type":"input_text","text":"hi"}]}]`,
			check: func(t *testing.T, items []Item) {
				if len(items) != 1 {
					t.Fatalf("len(items) = %d, want 1", len(items))
				}
				m := items[0].Message
				if m == nil {
					t.Fatalf("item did not route to a message: %+v", items[0])
				}
				if m.ID != "msg_1" {
					t.Errorf("ID = %q, want %q", m.ID, "msg_1")
				}
				if len(m.Content) != 1 || m.Content[0].Type != PartTypeInputText || m.Content[0].Text != "hi" {
					t.Errorf("Content = %+v", m.Content)
				}
			},
		},
		{
			// The bare item_reference shape: only an id, type absent
			// entirely. The Vercel AI SDK sends exactly this to splice an
			// earlier turn back into a later one.
			name: "bare item_reference carries only an id",
			raw:  `[{"id":"msg_1"}]`,
			check: func(t *testing.T, items []Item) {
				if len(items) != 1 {
					t.Fatalf("len(items) = %d, want 1", len(items))
				}
				ref := items[0].Reference
				if ref == nil {
					t.Fatalf("item did not route to item_reference: %+v", items[0])
				}
				if ref.ID != "msg_1" {
					t.Errorf("ID = %q, want %q", ref.ID, "msg_1")
				}
				if ref.Type != ItemTypeItemReference {
					t.Errorf("Type = %q, want %q", ref.Type, ItemTypeItemReference)
				}
			},
		},
		{
			name: "function_call_output carries its call_id and output",
			raw:  `[{"type":"function_call_output","call_id":"call_1","output":"42"}]`,
			check: func(t *testing.T, items []Item) {
				if len(items) != 1 {
					t.Fatalf("len(items) = %d, want 1", len(items))
				}
				out := items[0].FunctionCallOutput
				if out == nil {
					t.Fatalf("item did not route to function_call_output: %+v", items[0])
				}
				if out.CallID != "call_1" {
					t.Errorf("CallID = %q, want %q", out.CallID, "call_1")
				}
				if out.Output != "42" {
					t.Errorf("Output = %q, want %q", out.Output, "42")
				}
			},
		},
		{
			name: "function_call carries its call_id and name",
			raw:  `[{"type":"function_call","call_id":"call_1","name":"lookup","arguments":"{}"}]`,
			check: func(t *testing.T, items []Item) {
				if len(items) != 1 {
					t.Fatalf("len(items) = %d, want 1", len(items))
				}
				fc := items[0].FunctionCall
				if fc == nil {
					t.Fatalf("item did not route to function_call: %+v", items[0])
				}
				if fc.CallID != "call_1" {
					t.Errorf("CallID = %q, want %q", fc.CallID, "call_1")
				}
				if fc.Name != "lookup" {
					t.Errorf("Name = %q, want %q", fc.Name, "lookup")
				}
			},
		},
		{
			name: "reasoning carries its summary",
			raw:  `[{"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"because"}]}]`,
			check: func(t *testing.T, items []Item) {
				if len(items) != 1 {
					t.Fatalf("len(items) = %d, want 1", len(items))
				}
				r := items[0].Reasoning
				if r == nil {
					t.Fatalf("item did not route to reasoning: %+v", items[0])
				}
				if r.ID != "rs_1" {
					t.Errorf("ID = %q, want %q", r.ID, "rs_1")
				}
				if len(r.Summary) != 1 || r.Summary[0].Text != "because" {
					t.Errorf("Summary = %+v", r.Summary)
				}
			},
		},
		{
			// A client that sends one turn without wrapping it in an array.
			name: "bare top-level object is treated as a single item",
			raw:  `{"role":"user","content":"solo"}`,
			check: func(t *testing.T, items []Item) {
				if len(items) != 1 {
					t.Fatalf("len(items) = %d, want 1", len(items))
				}
				m := items[0].Message
				if m == nil {
					t.Fatalf("item did not route to a message: %+v", items[0])
				}
				if len(m.Content) != 1 || m.Content[0].Text != "solo" {
					t.Errorf("Content = %+v", m.Content)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			items, err := ParseInput(json.RawMessage(tc.raw), ParseOptions{})
			if err != nil {
				t.Fatalf("ParseInput: unexpected error: %v", err)
			}
			tc.check(t, items)
		})
	}
}

func TestParseInputAcceptsAndCountsUnknownTypes(t *testing.T) {
	raw := `[{"role":"user","content":"hi"},{"type":"custom_tool_call","call_id":"call_1","name":"shell","input":"ls"}]`

	var seen []string
	opts := ParseOptions{OnUnknownType: func(itemType string) { seen = append(seen, itemType) }}

	items, err := ParseInput(json.RawMessage(raw), opts)
	if err != nil {
		t.Fatalf("ParseInput: unexpected error: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("len(items) = %d, want 2", len(items))
	}
	if items[0].Message == nil || items[0].Message.Role != ChatRoleUser {
		t.Fatalf("items[0] did not route to a user message: %+v", items[0])
	}
	if len(items[1].Unknown) == 0 {
		t.Fatalf("items[1].Unknown is empty for an unmodelled type")
	}
	if items[1].Type != "custom_tool_call" {
		t.Errorf("items[1].Type = %q, want %q", items[1].Type, "custom_tool_call")
	}

	// Decode the preserved bytes and check the actual value, not just that
	// some bytes landed in Unknown: a truncated or reordered preservation
	// would still pass a substring check on "call_1" appearing somewhere.
	var decoded struct {
		CallID string `json:"call_id"`
	}
	if err := json.Unmarshal(items[1].Unknown, &decoded); err != nil {
		t.Fatalf("Unmarshal of preserved Unknown bytes: %v", err)
	}
	if decoded.CallID != "call_1" {
		t.Errorf("preserved call_id = %q, want %q", decoded.CallID, "call_1")
	}

	if len(seen) != 1 {
		t.Fatalf("OnUnknownType fired %d times, want 1: %v", len(seen), seen)
	}
	if seen[0] != "custom_tool_call" {
		t.Errorf("OnUnknownType arg = %q, want %q", seen[0], "custom_tool_call")
	}
}

func TestParseInputPreservesEveryAcceptedButUnemittedType(t *testing.T) {
	// Accepted and preserved, but this service never emits a typed struct
	// for any of these: each must come back exactly as it went in.
	types := []string{
		"custom_tool_call",
		"custom_tool_call_output",
		"mcp_call",
		"mcp_list_tools",
		"mcp_approval_request",
		"mcp_approval_response",
		"a_type_the_spec_has_not_invented_yet",
	}
	for _, typ := range types {
		t.Run(typ, func(t *testing.T) {
			raw := `[{"type":"` + typ + `","id":"x_1"}]`
			var fired []string
			opts := ParseOptions{OnUnknownType: func(itemType string) { fired = append(fired, itemType) }}

			items, err := ParseInput(json.RawMessage(raw), opts)
			if err != nil {
				t.Fatalf("ParseInput(%s): unexpected error: %v", typ, err)
			}
			if len(items) != 1 {
				t.Fatalf("len(items) = %d, want 1", len(items))
			}
			if items[0].Type != typ {
				t.Errorf("Type = %q, want %q", items[0].Type, typ)
			}
			var decoded struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(items[0].Unknown, &decoded); err != nil {
				t.Fatalf("Unmarshal of preserved Unknown bytes: %v", err)
			}
			if decoded.ID != "x_1" {
				t.Errorf("preserved id = %q, want %q", decoded.ID, "x_1")
			}
			if len(fired) != 1 || fired[0] != typ {
				t.Errorf("OnUnknownType fired = %v, want [%s]", fired, typ)
			}
		})
	}
}

func TestParseInputDegradesMalformedArrayEntryInsteadOfFailingWholeRequest(t *testing.T) {
	// One garbage entry (a bare number) and one entry whose declared type is
	// known but whose own field contradicts its shape (call_id must be a
	// string) sit alongside a perfectly good message. Neither may cost the
	// two good entries: a client replaying history can't have one bad item
	// break every turn since.
	raw := `[{"role":"user","content":"hi"}, 42, {"type":"function_call_output","call_id":123}]`
	var fired []string
	opts := ParseOptions{OnUnknownType: func(itemType string) { fired = append(fired, itemType) }}

	items, err := ParseInput(json.RawMessage(raw), opts)
	if err != nil {
		t.Fatalf("ParseInput: unexpected error: %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("len(items) = %d, want 3", len(items))
	}
	if items[0].Message == nil || items[0].Message.Role != ChatRoleUser {
		t.Fatalf("items[0] did not route to a user message: %+v", items[0])
	}
	if items[1].Type != unknownTypeLabel {
		t.Errorf("items[1].Type = %q, want %q", items[1].Type, unknownTypeLabel)
	}
	if string(items[1].Unknown) != "42" {
		t.Errorf("items[1].Unknown = %q, want %q", items[1].Unknown, "42")
	}
	if items[2].Type != unknownTypeLabel {
		t.Errorf("items[2].Type = %q, want %q", items[2].Type, unknownTypeLabel)
	}
	if len(fired) != 2 {
		t.Fatalf("OnUnknownType fired %d times, want 2: %v", len(fired), fired)
	}
}

func TestParseInputRejectsOnlyStructuralGarbage(t *testing.T) {
	t.Run("bare object with no type role or id errors", func(t *testing.T) {
		items, err := ParseInput(json.RawMessage(`{"not":"a list"}`), ParseOptions{})
		if err == nil {
			t.Fatalf("ParseInput: expected an error, got items=%+v", items)
		}
	})

	t.Run("bare object with a self-contradictory known type errors", func(t *testing.T) {
		items, err := ParseInput(json.RawMessage(`{"type":"function_call_output","call_id":123}`), ParseOptions{})
		if err == nil {
			t.Fatalf("ParseInput: expected an error, got items=%+v", items)
		}
	})

	t.Run("invalid json errors", func(t *testing.T) {
		items, err := ParseInput(json.RawMessage(`{"role": }`), ParseOptions{})
		if err == nil {
			t.Fatalf("ParseInput: expected an error, got items=%+v", items)
		}
	})

	t.Run("bare number is neither string array nor object", func(t *testing.T) {
		items, err := ParseInput(json.RawMessage(`42`), ParseOptions{})
		if err == nil {
			t.Fatalf("ParseInput: expected an error, got items=%+v", items)
		}
	})

	t.Run("nil input is an empty turn", func(t *testing.T) {
		items, err := ParseInput(nil, ParseOptions{})
		if err != nil {
			t.Fatalf("ParseInput: unexpected error: %v", err)
		}
		if len(items) != 0 {
			t.Fatalf("len(items) = %d, want 0", len(items))
		}
	})
}

func TestParseInputPreservesUnknownObjectItemByteForByte(t *testing.T) {
	// Keys are deliberately out of alphabetical order, and the two numeric
	// fields are deliberately fragile to a "preserve" implementation that
	// decodes into a map and re-marshals: 1.50 loses its trailing zero and
	// the integer exceeds float64's exact range, so either value flips
	// silently the moment Unknown is reconstructed instead of stored as the
	// client's own bytes. Checking that a few named fields survive (as the
	// other tests in this file do) cannot see either kind of corruption.
	const object = `{"type":"custom_tool_call","call_id":"call_9","name":"shell","input":"ls -la","count":1.50,"big":9007199254740993}`
	raw := `[` + object + `]`

	items, err := ParseInput(json.RawMessage(raw), ParseOptions{})
	if err != nil {
		t.Fatalf("ParseInput: unexpected error: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("len(items) = %d, want 1", len(items))
	}
	if !bytes.Equal(items[0].Unknown, []byte(object)) {
		t.Fatalf("Unknown payload mismatch:\n got  %s\n want %s", items[0].Unknown, object)
	}

	// The whole point of preserving the raw bytes is that a later
	// store-and-replay cycle reproduces the client's own bytes exactly, key
	// order and number formatting included, so check the item's own
	// Marshal too rather than only the intermediate Unknown field.
	got, err := json.Marshal(items[0])
	if err != nil {
		t.Fatalf("Marshal: unexpected error: %v", err)
	}
	if !bytes.Equal(got, []byte(object)) {
		t.Fatalf("round trip mismatch:\n got  %s\n want %s", got, object)
	}
}

func TestParseInputMessageBranchWinsOverReferenceWhenBothRoleAndIDPresent(t *testing.T) {
	// role and id can both arrive on one entry with no type field: role
	// alone is what the loose EasyInputMessage shape sends, but nothing
	// stops a client also carrying an id on it. Item.UnmarshalJSON checks
	// the message case before the item_reference case, so role wins; this
	// pins that precedence rather than leaving it correct only by accident
	// of branch ordering.
	raw := `[{"role":"user","id":"msg_1","content":"hi"}]`

	items, err := ParseInput(json.RawMessage(raw), ParseOptions{})
	if err != nil {
		t.Fatalf("ParseInput: unexpected error: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("len(items) = %d, want 1", len(items))
	}
	if items[0].Reference != nil {
		t.Fatalf("routed to item_reference instead of message: %+v", items[0])
	}
	m := items[0].Message
	if m == nil {
		t.Fatalf("did not route to message: %+v", items[0])
	}
	if m.ID != "msg_1" {
		t.Errorf("ID = %q, want %q", m.ID, "msg_1")
	}
	if len(m.Content) != 1 || m.Content[0].Text != "hi" {
		t.Errorf("Content = %+v", m.Content)
	}
}
