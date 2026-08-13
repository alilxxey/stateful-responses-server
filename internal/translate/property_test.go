package translate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"
)

// conversation returns a fresh ten-item history covering the shapes
// RenderMessages/AppendMessages branch on: a user turn that triggers
// reasoning plus two PARALLEL tool calls, both results answered in call
// order, the assistant's own final answer, and two more ordinary turns —
// one complete (user, then assistant), one left open (a trailing user
// message with no answer yet, the shape a live conversation sits in between
// turns). Every property below calls this fresh rather than sharing one
// slice, specifically so a bug where rendering mutated an item in place
// could not leak state from one property's own history into another's.
func conversation() []HistoryItem {
	return []HistoryItem{
		hist("resp_1", 0, 0, msg(ChatRoleUser, "What's the weather in NYC and SF?")),
		hist("resp_1", 1, 0, reasoning("Two independent lookups, one per city.")),
		hist("resp_1", 1, 1, call("call_nyc", "get_weather", `{"city":"nyc"}`)),
		hist("resp_1", 1, 2, call("call_sf", "get_weather", `{"city":"sf"}`)),
		hist("resp_2", 0, 0, callOut("call_nyc", "58F, overcast")),
		hist("resp_2", 0, 1, callOut("call_sf", "64F, clear")),
		hist("resp_2", 1, 0, msg(ChatRoleAssistant, "NYC is 58F and overcast, SF is 64F and clear.")),
		hist("resp_3", 0, 0, msg(ChatRoleUser, "Thanks. What about tomorrow?")),
		hist("resp_3", 1, 0, msg(ChatRoleAssistant, "I don't have a forecast tool, only current conditions.")),
		hist("resp_4", 0, 0, msg(ChatRoleUser, "Fair enough, that's all for now.")),
	}
}

// strictOpts returns RenderOptions matching conversation()'s own shape: a
// leading instructions message, and every drift callback wired to fail the
// test rather than silently accept a role, item kind or ghost call id
// conversation() was never built to produce. A property comparing two
// renders that both silently dropped the same three items would still agree
// byte for byte — these callbacks are what turns that into a loud failure
// instead of an agreement on a truncated conversation.
func strictOpts(t *testing.T) RenderOptions {
	t.Helper()
	instructions := "You are a helpful assistant with weather tools."
	return RenderOptions{
		Instructions: &instructions,
		OnUnknownRole: func(role string) {
			t.Errorf("unexpected OnUnknownRole(%q): conversation() only uses roles this layer renders", role)
		},
		OnUnknownItem: func(kind string) {
			t.Errorf("unexpected OnUnknownItem(%q): conversation() only uses item kinds this layer renders", kind)
		},
		OnUnknownCallID: func(callID string) {
			t.Errorf("unexpected OnUnknownCallID(%q): conversation() answers every call it opens, in order, with no ghosts", callID)
		},
	}
}

// renderAndHash is RenderMessages plus the two byte-shaped views the
// properties below compare: the exact wire/stored bytes (MarshalMessages)
// and the cache key those bytes hash to (PromptHash). Returning both from
// one render, rather than re-rendering per check, keeps a property from
// accidentally comparing bytes from one render against a hash from another.
func renderAndHash(t *testing.T, items []HistoryItem, opts RenderOptions) ([]byte, []byte) {
	t.Helper()
	messages := RenderMessages(items, opts)
	data, err := MarshalMessages(messages)
	if err != nil {
		t.Fatalf("MarshalMessages: unexpected error: %v", err)
	}
	return data, PromptHash(messages)
}

// TestPropertyRenderIsDeterministic pins RenderMessages/PromptHash as pure
// functions of their input, checked in the two directions that each catch a
// different failure and neither substitutes for the other:
//
//   - Two INDEPENDENTLY built copies of the same conversation (separate
//     struct trees, at different addresses) must render to identical bytes
//     and hash. This is the only direction that can tell a render that is a
//     pure function of VALUES apart from one that is a function of
//     ALLOCATION IDENTITY too: a render that embedded an item's own pointer,
//     or branched on it, would render two structurally identical items
//     differently depending on which one happened to land at which address,
//     and the direction below would never expose that, since it always
//     renders the exact same allocation both times.
//   - The SAME slice, rendered twice in a row, must also produce identical
//     bytes and hash. This direction, and only this one, catches a render
//     that writes into an item's own pointer fields in place: two
//     independent copies would each be mutated once, identically, and would
//     still agree with each other, so that check alone proves nothing about
//     input mutation. Measured directly: mutating RenderMessages to append a
//     space into item.FunctionCall.Arguments in place leaves the
//     independent-copies check above green on both bytes and hash, while
//     rendering one shared slice twice catches it immediately, because the
//     second render now reads what the first render already wrote.
func TestPropertyRenderIsDeterministic(t *testing.T) {
	firstBytes, firstHash := renderAndHash(t, conversation(), strictOpts(t))
	secondBytes, secondHash := renderAndHash(t, conversation(), strictOpts(t))

	if !bytes.Equal(firstBytes, secondBytes) {
		t.Fatalf("rendering two independently built copies of the same conversation diverged:\n1st %s\n2nd %s", firstBytes, secondBytes)
	}
	if !bytes.Equal(firstHash, secondHash) {
		t.Fatalf("PromptHash diverged across two independently built copies of the same conversation:\n1st %x\n2nd %x", firstHash, secondHash)
	}

	shared := conversation()
	sharedOpts := strictOpts(t)
	sharedFirstBytes, sharedFirstHash := renderAndHash(t, shared, sharedOpts)
	sharedSecondBytes, sharedSecondHash := renderAndHash(t, shared, sharedOpts)
	if !bytes.Equal(sharedFirstBytes, sharedSecondBytes) {
		t.Fatalf("rendering the SAME items slice twice diverged (RenderMessages wrote into an item's own field in place):\n1st %s\n2nd %s", sharedFirstBytes, sharedSecondBytes)
	}
	if !bytes.Equal(sharedFirstHash, sharedSecondHash) {
		t.Fatalf("PromptHash diverged across two renders of the SAME items slice:\n1st %x\n2nd %x", sharedFirstHash, sharedSecondHash)
	}
	if !bytes.Equal(firstBytes, sharedFirstBytes) {
		t.Fatalf("a fresh conversation() and a shared one render differently even before either is repeated:\nfresh  %s\nshared %s", firstBytes, sharedFirstBytes)
	}

	// Exercise check: a property that happened to compare two EMPTY or
	// single-message renders would still pass, having proven nothing about
	// the state machine this package's own doc comments describe. Assert
	// directly that this render is the multi-turn, multi-field-kind shape
	// conversation() is built to produce, so a future edit that trims
	// conversation() back down to something trivial fails loudly here
	// instead of leaving this property vacuously true.
	var decoded []ChatMessage
	if err := json.Unmarshal(firstBytes, &decoded); err != nil {
		t.Fatalf("Unmarshal rendered conversation: %v", err)
	}
	if len(decoded) < 8 {
		t.Fatalf("rendered conversation has only %d messages, want at least 8 (system, user, assistant+tools, 2 tool results, assistant, user, assistant, user): this property is meant to exercise a real multi-turn history, not a trivial one", len(decoded))
	}
	roles := map[string]bool{}
	toolCalls, toolResults := 0, 0
	for _, m := range decoded {
		roles[m.Role] = true
		if len(m.ToolCalls) > 0 {
			toolCalls += len(m.ToolCalls)
		}
		if m.Role == ChatRoleTool {
			toolResults++
		}
	}
	if !roles[ChatRoleSystem] || !roles[ChatRoleUser] || !roles[ChatRoleAssistant] || !roles[ChatRoleTool] {
		t.Fatalf("rendered conversation is missing a role family, want all of system/user/assistant/tool present: got roles %v", roles)
	}
	if toolCalls != 2 {
		t.Fatalf("rendered conversation carries %d tool_calls, want exactly 2 (the parallel pair)", toolCalls)
	}
	if toolResults != 2 {
		t.Fatalf("rendered conversation carries %d tool results, want exactly 2", toolResults)
	}
}

// TestPropertyMarshalUnmarshalRoundTripIsIdempotent renders conversation()
// once, then marshals and unmarshals it three times over, checking every
// marshalled generation lands on the identical bytes. A field this package's
// wire format models asymmetrically — written on marshal but not restored on
// unmarshal, or the reverse — would agree on the FIRST round trip (nothing
// to lose yet) and only drift starting with the second, which is exactly
// why one round trip alone would not be enough to catch it.
func TestPropertyMarshalUnmarshalRoundTripIsIdempotent(t *testing.T) {
	messages := RenderMessages(conversation(), strictOpts(t))
	if len(messages) < 8 {
		t.Fatalf("setup check: conversation() rendered only %d messages, want at least 8: too few field kinds to make this round trip meaningful", len(messages))
	}

	gen1, err := MarshalMessages(messages)
	if err != nil {
		t.Fatalf("MarshalMessages (generation 1): unexpected error: %v", err)
	}

	decoded1, err := UnmarshalMessages(gen1)
	if err != nil {
		t.Fatalf("UnmarshalMessages (generation 1): unexpected error: %v", err)
	}
	gen2, err := MarshalMessages(decoded1)
	if err != nil {
		t.Fatalf("MarshalMessages (generation 2): unexpected error: %v", err)
	}

	decoded2, err := UnmarshalMessages(gen2)
	if err != nil {
		t.Fatalf("UnmarshalMessages (generation 2): unexpected error: %v", err)
	}
	gen3, err := MarshalMessages(decoded2)
	if err != nil {
		t.Fatalf("MarshalMessages (generation 3): unexpected error: %v", err)
	}

	if !bytes.Equal(gen1, gen2) {
		t.Fatalf("round trip generation 1 -> 2 changed bytes:\ngen1 %s\ngen2 %s", gen1, gen2)
	}
	if !bytes.Equal(gen2, gen3) {
		t.Fatalf("round trip generation 2 -> 3 changed bytes:\ngen2 %s\ngen3 %s", gen2, gen3)
	}
	if !bytes.Equal(gen1, gen3) {
		t.Fatalf("round trip generation 1 -> 3 changed bytes even though 1->2 and 2->3 each individually matched:\ngen1 %s\ngen3 %s", gen1, gen3)
	}
}

// legalAppendCut reports whether cutting conversation()'s own items at
// position k — items[:k] stored as a prefix, items[k:] rendered as the next
// delta — is a cut AppendMessages's contract permits. Derived directly from
// each item's own (ResponseID, Origin) pair rather than hand-enumerated
// index literals, so a future edit to conversation() that reorders or
// resizes it cannot silently leave a stale index behind.
//
// Two adjacent items merge into ONE rendered assistant message (see
// RenderMessages's own Turn boundary rules on pendingAssistant) exactly when
// they are both OUTPUT items of the same response — reasoning and the tool
// calls it precedes, say. Cutting between them would split that one message
// in two. Two items sharing a ResponseID but NOT both carrying the output
// origin — two tool results filed as the same turn's own new input, for
// instance — accumulate into nothing on their own and may be cut apart
// freely; the boundary between them still holds a full render together.
func legalAppendCut(items []HistoryItem, k int) bool {
	if k == 0 || k == len(items) {
		return true
	}
	prev, next := items[k-1], items[k]
	sameOutputTurn := prev.ResponseID == next.ResponseID && prev.Origin == next.Origin && prev.Origin == originOutput
	return !sameOutputTurn
}

// countingOpts mirrors strictOpts' three render-time drift callbacks but
// counts instead of failing outright: strictOpts' own t.Errorf wiring
// already fails the whole test the instant one of them fires, which is
// enough to catch a genuine regression but attributes the failure to
// whichever subtest happens to be running when the shared *testing.T
// closure fires, not to the specific chain that produced it, and gives no
// number to assert on. A fresh counter per call gives the caller its own,
// correctly attributed assertion instead.
func countingOpts(instructions string) (RenderOptions, *int) {
	n := 0
	return RenderOptions{
		Instructions:    &instructions,
		OnUnknownRole:   func(string) { n++ },
		OnUnknownItem:   func(string) { n++ },
		OnUnknownCallID: func(string) { n++ },
	}, &n
}

// historyItemAtoms extracts every distinct piece of text conversation()'s
// own items themselves carry — independent of which ChatMessage boundary
// any of it ends up inside once rendered. Used only to tell a cut that
// merely fragments or reorders a turn apart from one that drops data
// outright: fragmentation changes WHERE an atom lands, never WHETHER it
// appears somewhere in the render at all.
func historyItemAtoms(items []HistoryItem) []string {
	var atoms []string
	for _, hi := range items {
		it := hi.Item
		switch {
		case it.Message != nil:
			atoms = append(atoms, renderContentText(it.Message.Content))
		case it.Reasoning != nil:
			atoms = append(atoms, ReasoningItemText(it.Reasoning))
		case it.FunctionCall != nil:
			atoms = append(atoms, it.FunctionCall.CallID, it.FunctionCall.Name, it.FunctionCall.Arguments)
		case it.FunctionCallOutput != nil:
			atoms = append(atoms, it.FunctionCallOutput.CallID, it.FunctionCallOutput.Output)
		}
	}
	return atoms
}

// TestPropertySnapshotPlusDeltasMatchesFullRender is the chunking-invariance
// property AppendMessages exists for: a stored prefix built up snapshot,
// then delta by delta, must render to bytes and a PromptHash identical to
// rendering the whole conversation in one RenderMessages call, or a real
// prefix-cache lookup keyed on one would silently miss the other with no
// error anywhere. That invariant is the one the whole prefix-reuse storage
// design rests on, so this sweeps every cut conversation()'s own ten items
// admit rather than pinning one chosen chain: a single chain leaves gaps a
// real regression can walk straight through — for instance an AppendMessages
// that strips the leading instructions message unconditionally, rather than
// only once the prefix is non-empty, escapes every OTHER property in this
// file too, since none of them exercise a genuinely empty prefix.
func TestPropertySnapshotPlusDeltasMatchesFullRender(t *testing.T) {
	items := conversation()
	opts := strictOpts(t)
	n := len(items)

	full := RenderMessages(items, opts)
	fullBytes, err := MarshalMessages(full)
	if err != nil {
		t.Fatalf("MarshalMessages (full render): unexpected error: %v", err)
	}
	fullHash := PromptHash(full)

	// The four-cut chain [0:1] [1:4] [4:6] [6:8] [8:]: kept as its own
	// explicit case because boundary 4 is worth naming directly — items[1:4]
	// is turn1's own OUTPUT (reasoning plus both parallel calls) stored on
	// its own, still open, and items[4:6] is turn2's own NEW input (both
	// results) rendered before turn2's own output exists at all. That is the
	// ordinary shape a real caller hits, not a contrived one: the prompt
	// sent to request turn2 has to be built before the model can answer it
	// (see AppendMessages's own doc comment on the prefix/delta split
	// routinely landing mid-run).
	t.Run("four_cut_chain", func(t *testing.T) {
		snapshot := RenderMessages(items[0:1], opts)
		afterTurn1 := AppendMessages(snapshot, items[1:4], opts)

		// Setup check, not the property itself: prove boundary 4 is
		// genuinely mid-run before trusting what happens next. If this ever
		// reports fewer than 2 open tool_calls, the boundary stopped
		// exercising the case this subtest exists for, and the
		// chunked/full comparison below would still pass for a reason that
		// has nothing to do with AppendMessages's own run-tracking.
		last := afterTurn1[len(afterTurn1)-1]
		if last.Role != ChatRoleAssistant || len(last.ToolCalls) != 2 || len(last.Content) != 0 {
			t.Fatalf("setup check: prefix after items[0:4] should end in one assistant message carrying 2 still-unanswered tool_calls and no content, got role=%q tool_calls=%d content=%q",
				last.Role, len(last.ToolCalls), last.Content)
		}

		afterTurn2Input := AppendMessages(afterTurn1, items[4:6], opts)
		afterTurn2 := AppendMessages(afterTurn2Input, items[6:8], opts)
		chunked := AppendMessages(afterTurn2, items[8:], opts)

		gotBytes, err := MarshalMessages(chunked)
		if err != nil {
			t.Fatalf("MarshalMessages (chunked render): unexpected error: %v", err)
		}
		if !bytes.Equal(fullBytes, gotBytes) {
			t.Fatalf("snapshot+delta rendering diverged from a full render (a bug here is in AppendMessages, not RenderMessages):\nfull    %s\nchunked %s", fullBytes, gotBytes)
		}
		if !bytes.Equal(fullHash, PromptHash(chunked)) {
			t.Fatalf("PromptHash diverged between snapshot+delta and full render:\nfull    %x\nchunked %x", fullHash, PromptHash(chunked))
		}
	})

	// The ONE path AppendMessages must honour Instructions on: a truly
	// empty (nil) prefix, distinct from a prefix that was itself rendered
	// from zero items (which already carries the leading system message —
	// see cut/k=0 below). This is exactly the case an unconditional
	// Instructions strip breaks and every other check in this file misses.
	t.Run("empty_prefix_honours_instructions", func(t *testing.T) {
		got := AppendMessages(nil, items, opts)
		gotBytes, err := MarshalMessages(got)
		if err != nil {
			t.Fatalf("MarshalMessages: unexpected error: %v", err)
		}
		if !bytes.Equal(gotBytes, fullBytes) {
			t.Fatalf("AppendMessages(nil, items, opts) diverged from a full render:\nfull %s\ngot  %s", fullBytes, gotBytes)
		}
	})

	// Single-cut sweep over every position: k=0 is the "prefix is nothing
	// but the leading system message" shape (RenderMessages(items[:0])
	// still honours Instructions on its own, so this differs from the
	// truly-empty-prefix case above), k=n is the end cut with an empty
	// delta, and every legal k in between asserts equality while every
	// illegal one asserts the documented divergence instead of merely
	// "not equal".
	for k := 0; k <= n; k++ {
		k := k
		t.Run(fmt.Sprintf("cut/k=%d", k), func(t *testing.T) {
			prefix := RenderMessages(items[:k], opts)
			chunked := AppendMessages(prefix, items[k:], opts)
			chunkedBytes, err := MarshalMessages(chunked)
			if err != nil {
				t.Fatalf("MarshalMessages: unexpected error: %v", err)
			}

			if legalAppendCut(items, k) {
				if !bytes.Equal(chunkedBytes, fullBytes) {
					t.Fatalf("cut %d is contract-legal but diverged from a full render:\nfull %s\ngot  %s", k, fullBytes, chunkedBytes)
				}
				if !bytes.Equal(PromptHash(chunked), fullHash) {
					t.Fatalf("cut %d: PromptHash diverged from a full render", k)
				}

				// Empty-delta no-op: appending nothing after this same cut
				// must change nothing, the shape a retried or no-op turn
				// takes (k=n is this family's own end-of-input case).
				noop := AppendMessages(prefix, nil, opts)
				noopBytes, err := MarshalMessages(noop)
				if err != nil {
					t.Fatalf("MarshalMessages: unexpected error: %v", err)
				}
				prefixBytes, err := MarshalMessages(prefix)
				if err != nil {
					t.Fatalf("MarshalMessages: unexpected error: %v", err)
				}
				if !bytes.Equal(noopBytes, prefixBytes) {
					t.Fatalf("cut %d: appending an empty delta changed the prefix:\nprefix %s\nnoop   %s", k, prefixBytes, noopBytes)
				}

				// Cut 5 is the only single cut that lands inside the
				// tool-RESULT run (both call_nyc and call_sf answered as
				// turn2's own input, cut 5 falls between them) rather than
				// at its edge, so it is the only one where the prefix
				// already contains a tool message answering an id the
				// prefix's own assistant turn also opened —
				// unansweredCallIDs' delete-on-tool-message branch has
				// nothing to delete at any OTHER legal cut in this fixture.
				// Checked directly against the real function, not just the
				// rendered outcome, so a mutation that stops deleting an
				// already-answered id is caught here even on a fixture
				// shape where the outcome happens to still match (see
				// unansweredCallIDs' own doc comment for why a reused id
				// would need a different fixture to expose the outcome
				// itself diverging).
				if k == 5 {
					got := unansweredCallIDs(prefix)
					if len(got) != 1 || got[0] != "call_sf" {
						t.Fatalf("setup check: unansweredCallIDs at cut 5 = %v, want exactly [\"call_sf\"]: call_nyc's own answer already sits earlier in this same prefix and must be deleted from the open set, not merely never added", got)
					}
				}
			} else {
				// Documented divergence: an illegal cut splits apart items
				// that belong to ONE accumulated assistant turn. On its
				// own, a single cut like this one fragments that turn into
				// two separate messages — see
				// TestAppendMessagesDivergesFromScratchWhenATurnIsSplitAcrossTheBoundary
				// for the general case pinned on its own fixture. That is
				// the MILD end of what an illegal cut can do: the two-cut
				// sweep below shows the worse shape two of them compound
				// into, an open call stranded behind a second assistant
				// turn rather than merely split into a message of its own.
				// This confirms THIS fixture's own single illegal cuts take
				// the fragmenting shape, not the stranding one.
				if bytes.Equal(chunkedBytes, fullBytes) {
					t.Fatalf("cut %d is contract-illegal (splits one assistant turn's own output) but matched a full render byte for byte: the documented divergence did not happen", k)
				}
				if len(chunked) <= len(full) {
					t.Fatalf("cut %d: illegal cut produced %d messages, want strictly more than the full render's %d (a split turn must fragment, not merely reorder)", k, len(chunked), len(full))
				}
			}
		})
	}

	// Exhaustive two-cut sweep: every (k1, k2) chain into three segments,
	// legal iff BOTH its own cuts are individually legal. 66 = every way to
	// choose two cut positions (with repetition, k1 <= k2) out of the 11
	// available on a ten-item history; 45 of those never touch either
	// illegal cut.
	//
	// An illegal chain is free to diverge from a full render — that
	// divergence is the contract violation callers are warned against — but
	// "diverges" alone says nothing about HOW: catastrophic misrouting and
	// benign reordering both satisfy mere non-equality equally well.
	// Cutting at both 3 and 4 is the concrete worst case: call_nyc's own
	// function_call lands in one assistant message and call_sf's in a
	// SECOND, separate one, so both results end up filed after the second
	// turn instead of immediately after the calls that opened them — an
	// open call stranded across an intervening assistant turn, which this
	// package's own positional tool-result matching (see RenderMessages'
	// Turn boundary rules) would misroute. Nothing about that divergence is
	// asserted false below; what IS asserted is that misuse can never get
	// WORSE than it: no genuine drift callback fires, no content the
	// conversation actually carried goes missing, and the result is never
	// strictly fewer messages than a correct render has.
	atoms := historyItemAtoms(items)
	legalChains, totalChains := 0, 0
	for k1 := 0; k1 <= n; k1++ {
		for k2 := k1; k2 <= n; k2++ {
			k1, k2 := k1, k2
			totalChains++
			wantLegal := legalAppendCut(items, k1) && legalAppendCut(items, k2)
			if wantLegal {
				legalChains++
			}
			t.Run(fmt.Sprintf("chain/k1=%d/k2=%d", k1, k2), func(t *testing.T) {
				chainOpts, drift := countingOpts(*opts.Instructions)
				stage1 := RenderMessages(items[:k1], chainOpts)
				stage2 := AppendMessages(stage1, items[k1:k2], chainOpts)
				stage3 := AppendMessages(stage2, items[k2:], chainOpts)
				gotBytes, err := MarshalMessages(stage3)
				if err != nil {
					t.Fatalf("MarshalMessages: unexpected error: %v", err)
				}

				if *drift != 0 {
					t.Fatalf("chain (%d,%d): %d unknown-drift callback(s) fired (ghost call id, unrecognised role or item): a well-formed conversation must never trigger these regardless of where it is cut", k1, k2, *drift)
				}

				if wantLegal {
					if !bytes.Equal(gotBytes, fullBytes) {
						t.Fatalf("chain (%d,%d) is contract-legal but diverged:\nfull %s\ngot  %s", k1, k2, fullBytes, gotBytes)
					}
					return
				}

				if bytes.Equal(gotBytes, fullBytes) {
					t.Fatalf("chain (%d,%d) is contract-illegal but matched a full render byte for byte", k1, k2)
				}
				if len(stage3) < len(full) {
					t.Fatalf("chain (%d,%d): illegal chain produced %d messages, fewer than the full render's %d: a cut may fragment or misorder a turn, but must never lose a whole message", k1, k2, len(stage3), len(full))
				}
				for _, atom := range atoms {
					if atom == "" {
						continue
					}
					// Searched for in its JSON-ENCODED form (quotes and all),
					// not the raw atom: an atom like a function_call's own
					// arguments string is itself JSON text, and wherever it
					// lands on the wire it is embedded as a plain STRING
					// field's value, with its own quotes backslash-escaped —
					// exactly what json.Marshal produces, and exactly what a
					// raw substring search would never match against.
					encoded, err := json.Marshal(atom)
					if err != nil {
						t.Fatalf("json.Marshal(%q): unexpected error: %v", atom, err)
					}
					if !bytes.Contains(gotBytes, encoded) {
						t.Fatalf("chain (%d,%d): lost content %q entirely, not found anywhere in the illegal render: a cut may reorder or fragment a turn, but must never drop what the conversation actually said", k1, k2, atom)
					}
				}
			})
		}
	}
	if totalChains != 66 || legalChains != 45 {
		t.Fatalf("setup check: two-cut sweep enumerated %d/%d legal/total chains, want 45/66 for conversation()'s own fixed shape", legalChains, totalChains)
	}
	t.Logf("two-cut sweep: %d/%d chains contract-legal", legalChains, totalChains)
}

// TestPropertyStorageRoundTripPreservesRenderedPrompt sends every item in
// conversation() through ToStored then FromStored — the seam
// internal/store's read/write path is built on — and checks the rendered
// prompt is unaffected: same bytes, same PromptHash, before and after. This
// is scoped to what the round trip is actually able to break: FromStored
// rebuilds an Item from Payload alone (StoredItem's Type/Role/CallID
// columns are read back only on the fallback path an unparseable payload
// takes — see FromStored's own doc comment), so this property cannot by
// itself catch a bug confined to those columns; storage_test.go's own
// TestStoredItemColumnsMirrorStoreItemTypes and
// TestToStoredEmptyRoleOrCallIDLeavesColumnNil already cover that ground
// directly.
func TestPropertyStorageRoundTripPreservesRenderedPrompt(t *testing.T) {
	items := conversation()
	opts := strictOpts(t)

	want := RenderMessages(items, opts)
	wantBytes, err := MarshalMessages(want)
	if err != nil {
		t.Fatalf("MarshalMessages (before round trip): unexpected error: %v", err)
	}
	wantHash := PromptHash(want)

	roundTripped := make([]HistoryItem, len(items))
	for i, hi := range items {
		stored, err := ToStored(hi.Item)
		if err != nil {
			t.Fatalf("ToStored(item %d): unexpected error: %v", i, err)
		}
		back, err := FromStored(stored.Type, stored.Payload)
		if err != nil {
			t.Fatalf("FromStored(item %d): unexpected error: %v", i, err)
		}
		roundTripped[i] = HistoryItem{ResponseID: hi.ResponseID, Origin: hi.Origin, Seq: hi.Seq, Item: back}
	}

	got := RenderMessages(roundTripped, strictOpts(t))
	gotBytes, err := MarshalMessages(got)
	if err != nil {
		t.Fatalf("MarshalMessages (after round trip): unexpected error: %v", err)
	}
	gotHash := PromptHash(got)

	if !bytes.Equal(wantBytes, gotBytes) {
		t.Fatalf("ToStored/FromStored round trip changed the rendered prompt:\nbefore %s\nafter  %s", wantBytes, gotBytes)
	}
	if !bytes.Equal(wantHash, gotHash) {
		t.Fatalf("ToStored/FromStored round trip changed PromptHash:\nbefore %x\nafter  %x", wantHash, gotHash)
	}
}

// TestPropertyConcatMessagesIsAssociative checks (a++b)++c == a++(b++c) over
// every way to cut conversation()'s own rendered messages into three
// (possibly empty) parts: exhaustive, not sampled, since there are only
// n+1 choose 2-ish split points for a history this size and exhaustive
// coverage is strictly stronger than any random subset of the same space
// would be. Each split runs as its own subtest so a failure names exactly
// which (i, j) diverged instead of drowning it in 54 passing neighbours.
//
// Two checks follow the associativity loop, both closing gaps associativity
// on its own was measured NOT to close:
//
//   - Associativity pins internal consistency, not which argument comes
//     first: x⊕y := y++x is ALSO associative, self-consistently, as its own
//     operator — (a⊕b)⊕c and a⊕(b⊕c) both reduce to c++b++a. Measured
//     directly: swapping ConcatMessages's own two arguments (out =
//     append(out, messages...); out = append(out, prefix...)) leaves every
//     subtest above green. The order check below closes that gap without
//     inventing a sixth property: prefix must be an exact, byte-identical
//     prefix of the result, at every split point already enumerated above.
//   - ConcatMessages's own doc comment additionally promises it never
//     appends into prefix's own backing array, specifically so two branches
//     built off the same stored prefix cannot corrupt each other.
//     Associativity over adjacent sub-slices of ONE parent array cannot
//     exercise that promise either — appending an already-adjacent,
//     already-in-place tail back into itself produces identical VALUES
//     whether or not the append actually reused memory, so a mutation that
//     deletes the defensive copy would still pass every subtest above too.
//     The capacity check gives prefix real spare capacity and confirms a
//     second, unrelated ConcatMessages call sharing it cannot change what an
//     earlier call already returned.
func TestPropertyConcatMessagesIsAssociative(t *testing.T) {
	messages := RenderMessages(conversation(), strictOpts(t))
	n := len(messages)
	if n < 8 {
		t.Fatalf("setup check: conversation() rendered only %d messages, want at least 8: too few split points to exercise a genuine three-way partition", n)
	}

	totalSplits := 0
	exercisedThreeWay := 0
	for i := 0; i <= n; i++ {
		for j := i; j <= n; j++ {
			i, j := i, j
			totalSplits++
			if i > 0 && j > i && j < n {
				exercisedThreeWay++
			}
			t.Run(fmt.Sprintf("i=%d/j=%d", i, j), func(t *testing.T) {
				a := messages[0:i]
				b := messages[i:j]
				c := messages[j:n]

				left := ConcatMessages(ConcatMessages(a, b), c)
				right := ConcatMessages(a, ConcatMessages(b, c))

				leftBytes, err := MarshalMessages(left)
				if err != nil {
					t.Fatalf("MarshalMessages((a++b)++c): unexpected error: %v", err)
				}
				rightBytes, err := MarshalMessages(right)
				if err != nil {
					t.Fatalf("MarshalMessages(a++(b++c)): unexpected error: %v", err)
				}
				if !bytes.Equal(leftBytes, rightBytes) {
					t.Fatalf("(a++b)++c != a++(b++c) at i=%d, j=%d (n=%d):\nleft  %s\nright %s", i, j, n, leftBytes, rightBytes)
				}
			})
		}
	}
	if exercisedThreeWay == 0 {
		t.Fatalf("no split point exercised a genuine three-way partition (a, b and c all non-empty): every one of the %d splits run was degenerate", totalSplits)
	}
	t.Logf("associativity: %d total splits, %d with a, b and c all non-empty", totalSplits, exercisedThreeWay)

	for i := 0; i <= n; i++ {
		a := messages[0:i]
		b := messages[i:n]
		got := ConcatMessages(a, b)
		if len(got) != len(a)+len(b) {
			t.Fatalf("len(ConcatMessages(a,b)) = %d, want %d (len(a)+len(b)) at i=%d", len(got), len(a)+len(b), i)
		}
		gotPrefix, err := MarshalMessages(got[:len(a)])
		if err != nil {
			t.Fatalf("MarshalMessages(got[:len(a)]) at i=%d: unexpected error: %v", i, err)
		}
		wantPrefix, err := MarshalMessages(a)
		if err != nil {
			t.Fatalf("MarshalMessages(a) at i=%d: unexpected error: %v", i, err)
		}
		if !bytes.Equal(gotPrefix, wantPrefix) {
			t.Fatalf("ConcatMessages(a,b)[:len(a)] != a at i=%d: prefix does not lead the result\n got  %s\n want %s", i, gotPrefix, wantPrefix)
		}
	}

	base := make([]ChatMessage, 2, 8)
	copy(base, messages[:2])
	branchA := ConcatMessages(base, messages[2:4])
	branchABefore, err := MarshalMessages(branchA)
	if err != nil {
		t.Fatalf("MarshalMessages(branchA, before second branch): unexpected error: %v", err)
	}

	_ = ConcatMessages(base, messages[4:6]) // a second, unrelated branch off the same shared-capacity prefix

	branchAAfter, err := MarshalMessages(branchA)
	if err != nil {
		t.Fatalf("MarshalMessages(branchA, after second branch): unexpected error: %v", err)
	}
	if !bytes.Equal(branchABefore, branchAAfter) {
		t.Fatalf("a second ConcatMessages call sharing prefix's backing array changed an earlier call's already-returned result:\nbefore %s\nafter  %s", branchABefore, branchAAfter)
	}

	// The capacity check above only gives PREFIX spare capacity, which
	// misses an implementation of the shape `if len(prefix) == 0 { return
	// messages }`: with an empty prefix that returns messages' own backing
	// array untouched, and every check above — including the capacity one —
	// passes it undetected, since none of them ever call ConcatMessages with
	// an empty prefix at all. Closed directly: mutate messages IN PLACE,
	// at an index already inside the result's own visible bounds (not a
	// spare-capacity position beyond it, which a slice's own length still
	// hides regardless of aliasing), and confirm the earlier result is
	// unaffected either way.
	aliasArg := append([]ChatMessage(nil), messages[:2]...)
	aliasResult := ConcatMessages(nil, aliasArg)
	aliasBefore, err := MarshalMessages(aliasResult)
	if err != nil {
		t.Fatalf("MarshalMessages(aliasResult, before mutating messages): unexpected error: %v", err)
	}

	aliasArg[0] = ChatMessage{Role: ChatRoleUser, Content: json.RawMessage(`"mutated after the fact"`)}

	aliasAfter, err := MarshalMessages(aliasResult)
	if err != nil {
		t.Fatalf("MarshalMessages(aliasResult, after mutating messages): unexpected error: %v", err)
	}
	if !bytes.Equal(aliasBefore, aliasAfter) {
		t.Fatalf("ConcatMessages(nil, messages) aliases messages' own backing array: mutating messages after the call changed the already-returned result:\nbefore %s\nafter  %s", aliasBefore, aliasAfter)
	}
}
