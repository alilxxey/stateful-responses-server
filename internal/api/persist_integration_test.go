//go:build integration

// This file proves persist.go's own two central guarantees against a real
// Postgres, not a mock (see internal/store/testpg's own package doc comment
// for why that distinction matters to every test in this file): a turn
// written through openTurn/persistInput/finishTurn replays through the
// exact history path a later turn's own request handling depends on
// (history.go's resolveHistory), and a conversation's own leading
// instructions message survives even when its prefix cache is never
// written at all — the fallback path an earlier fix already closed once
// for a from-items rebuild reading a stored response row; this is the
// first suite to reach that column through a real write rather than a
// fixture that pokes it directly.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
	"github.com/stateful-responses/stateful-responses-server/internal/ids"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
)

// newPersistTestServer builds a *Server against db with generous bounds,
// mirroring history_integration_test.go's own construction so both files
// exercise the same default shape of Server; snapshotInterval is the one
// value this file's own tests vary from case to case.
func newPersistTestServer(db *testpg.DB, snapshotInterval int) *Server {
	return New(Deps{
		Store: storeHandleFor(db.Store), MaxChainDepth: 50, MaxHistoryItems: 1000,
		PrefixWalkDepth: 50, MaxRequestBytes: testMaxRequestBytes, SnapshotInterval: snapshotInterval,
	})
}

// mustOpenTurn drives the real decodeCreate path (never a hand-built
// createRequest) so every fixture in this file starts from exactly the
// same body-parsing a live request goes through, then persists its own
// input items the same way a handler would immediately after opening the
// turn.
func mustOpenTurn(t *testing.T, s *Server, owner, bearer, body string) *turn {
	t.Helper()
	cr := mustDecodeCreateRequest(t, s, body)
	tr, apiErr := s.openTurn(context.Background(), owner, bearer, cr)
	if apiErr != nil {
		t.Fatalf("openTurn(%s): %+v", body, apiErr)
	}
	if err := s.persistInput(context.Background(), tr); err != nil {
		t.Fatalf("persistInput(%s): %v", tr.ID, err)
	}
	return tr
}

// mustFinishTurn renders assistantText as the turn's own single output
// message item, using the real translate.RenderMessages call a caller
// would use to turn it into the ChatMessage finishTurn's own
// assistantMessages parameter expects, then drives the real finishTurn
// synchronously: this file is about what gets persisted and how it
// replays, not about the detachment behaviour persist_test.go's own
// TestFinishTurnDetached... pair already covers against a fake store.
func mustFinishTurn(t *testing.T, s *Server, tr *turn, assistantText string) translate.Item {
	t.Helper()
	outputItem := translate.Item{Type: translate.ItemTypeMessage, Message: &translate.MessageItem{
		Role: translate.ChatRoleAssistant, Content: []translate.ContentPart{translate.NewOutputText(assistantText)},
	}}
	assistantMessages := translate.RenderMessages([]translate.HistoryItem{{Item: outputItem}}, translate.RenderOptions{})
	resp := &translate.Response{
		Status: translate.StatusCompleted,
		Usage:  translate.UsageFromChat(&translate.ChatUsage{PromptTokens: 11, CompletionTokens: 3, TotalTokens: 14}),
	}
	s.finishTurn(context.Background(), tr, resp, []translate.Item{outputItem}, assistantMessages)
	return outputItem
}

// --- the property this whole task exists to prove: persist, then replay ---

// TestPersistedTurnReplaysThroughThePrefixPathByteForByte persists a real
// turn end to end, opens a follow-up turn referencing it, and compares the
// follow-up's own rendered t.Messages against an independently rebuilt
// expectation — computed by rendering the exact same items through
// RenderMessages/AppendMessages directly, never by trusting the mechanism
// under test to grade itself — both as raw wire bytes and as PromptHash,
// not merely "both non-empty" or "same length".
func TestPersistedTurnReplaysThroughThePrefixPathByteForByte(t *testing.T) {
	db := testpg.Open(t)
	s := newPersistTestServer(db, 10)
	const owner = "owner-persist-prefix-roundtrip"

	tr1 := mustOpenTurn(t, s, owner, "bearer-1", `{"model":"m","instructions":"You are terse.","input":"What is 2+2?"}`)
	out1 := mustFinishTurn(t, s, tr1, "4.")
	if len(tr1.Req.InputItems) != 1 {
		t.Fatalf("tr1 input items = %d, want exactly 1 (a bare string input parses to one user message)", len(tr1.Req.InputItems))
	}

	tr2 := mustOpenTurn(t, s, owner, "bearer-1", fmt.Sprintf(`{"model":"m","input":"And 3+3?","previous_response_id":%q}`, tr1.ID))
	if !tr2.History.FromPrefix {
		t.Fatal("tr2.History.FromPrefix = false, want true: a snapshot was just written for tr1")
	}
	if len(tr2.Req.InputItems) != 1 {
		t.Fatalf("tr2 input items = %d, want exactly 1", len(tr2.Req.InputItems))
	}

	instructions := "You are terse."
	wantHistory := translate.RenderMessages([]translate.HistoryItem{
		{Item: tr1.Req.InputItems[0]},
		{Item: out1},
	}, translate.RenderOptions{Instructions: &instructions})
	wantTr2Messages := translate.AppendMessages(wantHistory, []translate.HistoryItem{
		{Item: tr2.Req.InputItems[0]},
	}, translate.RenderOptions{})

	gotBytes, err := translate.MarshalMessages(tr2.Messages)
	if err != nil {
		t.Fatalf("MarshalMessages(tr2.Messages): %v", err)
	}
	wantBytes, err := translate.MarshalMessages(wantTr2Messages)
	if err != nil {
		t.Fatalf("MarshalMessages(want): %v", err)
	}
	if !bytes.Equal(gotBytes, wantBytes) {
		t.Fatalf("tr2.Messages =\n%s\nwant\n%s", gotBytes, wantBytes)
	}
	if !bytes.Equal(translate.PromptHash(tr2.Messages), translate.PromptHash(wantTr2Messages)) {
		t.Fatal("tr2.Messages PromptHash disagrees with the independently rendered expectation")
	}
}

// TestInstructionsSurviveItemsFallbackWhenNoPrefixWasEverWritten pins the
// property the responses.instructions column exists for: a from-items
// history rebuild recovers a conversation's leading instructions message
// from that stored column, not from a prefix blob that, here, was
// deliberately never written at all — the exact shape a pod that persisted
// a turn's input and then died before ever reaching savePrefix would leave
// behind.
func TestInstructionsSurviveItemsFallbackWhenNoPrefixWasEverWritten(t *testing.T) {
	db := testpg.Open(t)
	s := newPersistTestServer(db, 10)
	const owner = "owner-persist-items-fallback"
	const instructions = "You only answer in haiku."

	tr1 := mustOpenTurn(t, s, owner, "bearer-1", fmt.Sprintf(`{"model":"m","instructions":%q,"input":"Tell me about the weather."}`, instructions))
	// No finishTurn/savePrefix call for tr1 at all: its response row and
	// input item are both real (openTurn + persistInput already wrote
	// them), but no prefix blob exists for it. Marking it completed
	// directly, rather than through finishTurn, is what isolates "a
	// completed turn with no prefix blob" without also writing the one
	// thing this test needs absent.
	now := time.Now().UTC()
	if err := db.Store.SetResponseStatus(context.Background(), owner, tr1.ID, store.StatusUpdate{
		Status: store.StatusCompleted, CompletedAt: &now,
	}); err != nil {
		t.Fatalf("SetResponseStatus(tr1): %v", err)
	}

	tr2 := mustOpenTurn(t, s, owner, "bearer-1", fmt.Sprintf(`{"model":"m","input":"Go on.","previous_response_id":%q}`, tr1.ID))

	if tr2.History.FromPrefix {
		t.Fatal("tr2.History.FromPrefix = true, want false: no prefix blob was ever written for tr1")
	}
	if len(tr2.Messages) == 0 || tr2.Messages[0].Role != translate.ChatRoleSystem {
		t.Fatalf("tr2.Messages[0] = %+v, want a leading system message recovered from tr1's own stored Instructions column", tr2.Messages)
	}
	var leading string
	if err := json.Unmarshal(tr2.Messages[0].Content, &leading); err != nil || leading != instructions {
		t.Fatalf("tr2.Messages[0].Content = %s, want %q", tr2.Messages[0].Content, instructions)
	}
}

// TestFollowUpTurnResendingInstructionsDoesNotApplyOrDuplicateThem proves
// AssembleOptions.InstructionsApplied and the rendered message array agree
// with each other on a follow-up turn that resends its own instructions
// field: history.Messages is non-empty (tr1's own leading system message
// already lives inside it), so AppendMessages strips the resend before
// rendering, and InstructionsApplied must report exactly that rather than
// merely mirroring "the client set instructions on THIS request", which a
// root turn's own analogous test cannot distinguish from this case since
// both start from Instructions != nil.
func TestFollowUpTurnResendingInstructionsDoesNotApplyOrDuplicateThem(t *testing.T) {
	db := testpg.Open(t)
	s := newPersistTestServer(db, 10)
	const owner = "owner-persist-resent-instructions"

	tr1 := mustOpenTurn(t, s, owner, "b", `{"model":"m","instructions":"root instructions","input":"one"}`)
	mustFinishTurn(t, s, tr1, "one-answer")

	tr2 := mustOpenTurn(t, s, owner, "b", fmt.Sprintf(
		`{"model":"m","instructions":"resent instructions","input":"two","previous_response_id":%q}`, tr1.ID))

	if tr2.Assemble.InstructionsApplied {
		t.Fatal("tr2.Assemble.InstructionsApplied = true, want false: a follow-up's own resent instructions must not be reported as applied")
	}
	systemCount := 0
	for _, m := range tr2.Messages {
		if m.Role == translate.ChatRoleSystem {
			systemCount++
		}
	}
	if systemCount != 1 {
		t.Fatalf("tr2.Messages contains %d system messages, want exactly 1 (tr1's own, not a duplicate from tr2's resend)", systemCount)
	}
}

// TestSavePrefixSnapshotDeltaSnapshotSequenceIsWalkableEndToEnd builds a
// three-turn chain under SnapshotInterval=2 and checks both what
// savePrefix chose to write at each hop (snapshot, then delta, then a
// fresh snapshot once the interval was reached) and, independently, that
// the resulting mixed chain is genuinely walkable and hash-verifies
// through the real recursive WalkPrefixChain query a follow-up turn
// depends on — not merely that each row looks right in isolation.
func TestSavePrefixSnapshotDeltaSnapshotSequenceIsWalkableEndToEnd(t *testing.T) {
	db := testpg.Open(t)
	s := newPersistTestServer(db, 2)
	const owner = "owner-persist-snapshot-cycle"

	tr1 := mustOpenTurn(t, s, owner, "b", `{"model":"m","input":"one"}`)
	mustFinishTurn(t, s, tr1, "one-answer")
	blob1, err := db.Store.GetPrefixBlob(context.Background(), tr1.ID)
	if err != nil {
		t.Fatalf("GetPrefixBlob(tr1): %v", err)
	}
	if blob1.Kind != store.BlobSnapshot {
		t.Fatalf("tr1 blob kind = %v, want a snapshot (root turn)", blob1.Kind)
	}

	tr2 := mustOpenTurn(t, s, owner, "b", fmt.Sprintf(`{"model":"m","input":"two","previous_response_id":%q}`, tr1.ID))
	mustFinishTurn(t, s, tr2, "two-answer")
	blob2, err := db.Store.GetPrefixBlob(context.Background(), tr2.ID)
	if err != nil {
		t.Fatalf("GetPrefixBlob(tr2): %v", err)
	}
	if blob2.Kind != store.BlobDelta {
		t.Fatalf("tr2 blob kind = %v, want a delta (chain length 1 is under the interval of 2)", blob2.Kind)
	}
	if blob2.ParentID == nil || *blob2.ParentID != tr1.ID {
		t.Fatalf("tr2 blob parent = %v, want %q", blob2.ParentID, tr1.ID)
	}

	tr3 := mustOpenTurn(t, s, owner, "b", fmt.Sprintf(`{"model":"m","input":"three","previous_response_id":%q}`, tr2.ID))
	if !tr3.History.FromPrefix {
		t.Fatal("tr3.History.FromPrefix = false, want true: the snapshot+delta chain behind tr2 must be walkable and hash-verify")
	}
	if tr3.History.PrefixChainLen != 2 {
		t.Fatalf("tr3.History.PrefixChainLen = %d, want 2 (tr1's snapshot plus tr2's delta)", tr3.History.PrefixChainLen)
	}
	mustFinishTurn(t, s, tr3, "three-answer")
	blob3, err := db.Store.GetPrefixBlob(context.Background(), tr3.ID)
	if err != nil {
		t.Fatalf("GetPrefixBlob(tr3): %v", err)
	}
	if blob3.Kind != store.BlobSnapshot {
		t.Fatalf("tr3 blob kind = %v, want a fresh snapshot (chain length reached the interval of 2)", blob3.Kind)
	}
}

// --- what finishTurn actually persists ---

// TestFinishTurnPersistsUsageStatusAndItemsExactly checks the four things
// finishTurn's own doc comment claims it writes, each by decoded value: the
// terminal status and a real CompletedAt no earlier than the turn's own
// CreatedAt, the exact usage numbers resp.Usage carried, and both the
// input and the output item rows, decoded back through translate.FromStored
// and checked by role and by id, not merely counted.
func TestFinishTurnPersistsUsageStatusAndItemsExactly(t *testing.T) {
	db := testpg.Open(t)
	s := newPersistTestServer(db, 10)
	const owner = "owner-persist-finish-fields"

	tr := mustOpenTurn(t, s, owner, "b", `{"model":"m","input":"hi"}`)
	outputItem := mustFinishTurn(t, s, tr, "hello back")

	got, err := db.Store.GetResponse(context.Background(), owner, tr.ID)
	if err != nil {
		t.Fatalf("GetResponse: %v", err)
	}
	if got.Status != store.StatusCompleted {
		t.Fatalf("Status = %q, want %q", got.Status, store.StatusCompleted)
	}
	if got.CompletedAt == nil {
		t.Fatal("CompletedAt = nil, want set")
	}
	if got.CompletedAt.Before(tr.CreatedAt) {
		t.Fatalf("CompletedAt %v is before CreatedAt %v", *got.CompletedAt, tr.CreatedAt)
	}

	var usage translate.Usage
	if err := json.Unmarshal(got.Usage, &usage); err != nil {
		t.Fatalf("unmarshal usage %s: %v", got.Usage, err)
	}
	if usage.InputTokens != 11 || usage.OutputTokens != 3 || usage.TotalTokens != 14 {
		t.Fatalf("usage = %+v, want {InputTokens:11 OutputTokens:3 TotalTokens:14}", usage)
	}

	items, err := db.Store.ListResponseItems(context.Background(), owner, tr.ID)
	if err != nil {
		t.Fatalf("ListResponseItems: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("len(items) = %d, want 2 (1 input + 1 output)", len(items))
	}
	var sawInput, sawOutput bool
	for _, it := range items {
		decoded, err := translate.FromStored(it.Type, it.Payload)
		if err != nil {
			t.Fatalf("FromStored(%s): %v", it.Payload, err)
		}
		switch it.Origin {
		case store.OriginInput:
			sawInput = true
			if decoded.Message == nil || decoded.Message.Role != translate.ChatRoleUser {
				t.Fatalf("input item decoded = %+v, want a user message", decoded)
			}
		case store.OriginOutput:
			sawOutput = true
			if decoded.Message == nil || decoded.Message.Role != translate.ChatRoleAssistant {
				t.Fatalf("output item decoded = %+v, want an assistant message", decoded)
			}
			if decoded.ID() != outputItem.ID() {
				t.Fatalf("output item id = %q, want %q", decoded.ID(), outputItem.ID())
			}
		default:
			t.Fatalf("item %+v has an unexpected Origin", it)
		}
	}
	if !sawInput || !sawOutput {
		t.Fatalf("sawInput=%v sawOutput=%v, want both true", sawInput, sawOutput)
	}
}

// TestFinishTurnPersistsFailureStatusAndError proves the failure branch of
// the same status write: resp.Error reaches the stored row, decodable back
// into the exact code and message it carried.
func TestFinishTurnPersistsFailureStatusAndError(t *testing.T) {
	db := testpg.Open(t)
	s := newPersistTestServer(db, 10)
	const owner = "owner-persist-finish-failure"

	tr := mustOpenTurn(t, s, owner, "b", `{"model":"m","input":"hi"}`)
	resp := &translate.Response{
		Status: translate.StatusFailed,
		Usage:  translate.UsageFromChat(nil),
		Error:  &translate.ResponseError{Code: translate.CodeServerError, Message: "upstream exploded"},
	}
	s.finishTurn(context.Background(), tr, resp, nil, nil)

	got, err := db.Store.GetResponse(context.Background(), owner, tr.ID)
	if err != nil {
		t.Fatalf("GetResponse: %v", err)
	}
	if got.Status != store.StatusFailed {
		t.Fatalf("Status = %q, want %q", got.Status, store.StatusFailed)
	}
	var errObj translate.ResponseError
	if err := json.Unmarshal(got.Error, &errObj); err != nil {
		t.Fatalf("unmarshal error %s: %v", got.Error, err)
	}
	if errObj.Code != translate.CodeServerError || errObj.Message != "upstream exploded" {
		t.Fatalf("error = %+v, want {Code:%q Message:%q}", errObj, translate.CodeServerError, "upstream exploded")
	}
}

// --- a failed turn contributes nothing to a follow-up turn's prompt ---

// TestFinishTurnFailedStatusWritesNoPrefixBlobButKeepsTheItemRow is the
// direct, single-hop proof behind historyReplayable's gate on savePrefix:
// a turn whose outcome is StatusFailed must leave prefix_blobs untouched
// for that response id, while its output item row - kept for an
// operator's own forensics - still lands exactly as any other turn's would.
func TestFinishTurnFailedStatusWritesNoPrefixBlobButKeepsTheItemRow(t *testing.T) {
	db := testpg.Open(t)
	s := newPersistTestServer(db, 10)
	const owner = "owner-persist-failed-no-blob"

	tr := mustOpenTurn(t, s, owner, "b", `{"model":"m","input":"hi"}`)
	outputItem := translate.Item{Type: translate.ItemTypeMessage, Message: &translate.MessageItem{
		Role: translate.ChatRoleAssistant, Content: []translate.ContentPart{translate.NewOutputText("partial, unseen")},
	}}
	assistantMessages := translate.RenderMessages([]translate.HistoryItem{{Item: outputItem}}, translate.RenderOptions{})
	resp := &translate.Response{
		Status: translate.StatusFailed,
		Usage:  translate.UsageFromChat(nil),
		Error:  &translate.ResponseError{Code: translate.CodeServerError, Message: "the client disconnected before the response completed"},
	}
	s.finishTurn(context.Background(), tr, resp, []translate.Item{outputItem}, assistantMessages)

	got, err := db.Store.GetResponse(context.Background(), owner, tr.ID)
	if err != nil {
		t.Fatalf("GetResponse: %v", err)
	}
	if got.Status != store.StatusFailed {
		t.Fatalf("Status = %q, want %q", got.Status, store.StatusFailed)
	}

	if _, err := db.Store.GetPrefixBlob(context.Background(), tr.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetPrefixBlob(%s) err = %v, want store.ErrNotFound: a failed turn must never write a prefix blob", tr.ID, err)
	}

	items, err := db.Store.ListResponseItems(context.Background(), owner, tr.ID)
	if err != nil {
		t.Fatalf("ListResponseItems: %v", err)
	}
	var foundOutput bool
	for _, it := range items {
		if it.Origin == store.OriginOutput {
			foundOutput = true
		}
	}
	if !foundOutput {
		t.Fatal("no output item row was persisted: item rows must stay reachable for an operator's own forensics even when the turn failed")
	}
}

// TestResolveHistoryRefusesAFailedPreviousResponseButStillReplaysAnIncompleteOne
// is the two-outcome proof behind historyReplayable's OTHER call site:
// a follow-up turn naming a FAILED response as previous_response_id must be
// refused outright, with a truthful 400 naming the field rather than the
// tenancy-hiding 404 a missing or foreign id gets - the caller already
// proved it owns this exact id by naming a row WalkResponseChain's own
// owner filter actually resolved, so there is no enumeration risk left to
// protect by pretending the id is unknown - while one naming an INCOMPLETE
// response (a token-budget cutoff, real content the client actually
// received) must still succeed and actually carry that content into the
// new turn's own rendered messages, not merely avoid erroring.
func TestResolveHistoryRefusesAFailedPreviousResponseButStillReplaysAnIncompleteOne(t *testing.T) {
	db := testpg.Open(t)
	s := newPersistTestServer(db, 10)
	const owner = "owner-persist-history-status-filter"

	failedTurn := mustOpenTurn(t, s, owner, "b", `{"model":"m","input":"question that never got answered"}`)
	s.finishTurn(context.Background(), failedTurn, &translate.Response{
		Status: translate.StatusFailed,
		Usage:  translate.UsageFromChat(nil),
		Error:  &translate.ResponseError{Code: translate.CodeServerError, Message: "the client disconnected before the response completed"},
	}, nil, nil)

	cr := mustDecodeCreateRequest(t, s, fmt.Sprintf(`{"model":"m","input":"go on","previous_response_id":%q}`, failedTurn.ID))
	_, apiErr := s.openTurn(context.Background(), owner, "b", cr)
	if apiErr == nil {
		t.Fatal("openTurn(previous_response_id = a FAILED turn) apiErr = nil, want a real error: a client must never be able to build a prompt on a turn it never actually received")
	}
	if apiErr.status != http.StatusBadRequest {
		t.Fatalf("openTurn(previous_response_id = a FAILED turn) status = %d, want %d", apiErr.status, http.StatusBadRequest)
	}
	if apiErr.param != "previous_response_id" {
		t.Fatalf("openTurn(previous_response_id = a FAILED turn) param = %q, want %q", apiErr.param, "previous_response_id")
	}

	incompleteOutput := translate.Item{Type: translate.ItemTypeMessage, Message: &translate.MessageItem{
		Role: translate.ChatRoleAssistant, Content: []translate.ContentPart{translate.NewOutputText("truncated but delivered")},
	}}
	incompleteMessages := translate.RenderMessages([]translate.HistoryItem{{Item: incompleteOutput}}, translate.RenderOptions{})
	incompleteTurn := mustOpenTurn(t, s, owner, "b", `{"model":"m","input":"a question that ran out of budget"}`)
	s.finishTurn(context.Background(), incompleteTurn, &translate.Response{
		Status:            translate.StatusIncomplete,
		Usage:             translate.UsageFromChat(nil),
		IncompleteDetails: &translate.IncompleteDetails{Reason: translate.IncompleteReasonMaxOutputTokens},
	}, []translate.Item{incompleteOutput}, incompleteMessages)

	tr2 := mustOpenTurn(t, s, owner, "b", fmt.Sprintf(`{"model":"m","input":"go on","previous_response_id":%q}`, incompleteTurn.ID))
	var foundIncompleteAnswer bool
	for _, m := range tr2.Messages {
		if m.Role != translate.ChatRoleAssistant {
			continue
		}
		var text string
		if json.Unmarshal(m.Content, &text) == nil && text == "truncated but delivered" {
			foundIncompleteAnswer = true
		}
	}
	if !foundIncompleteAnswer {
		t.Fatalf("tr2.Messages = %+v, want the incomplete turn's own delivered content replayed into it", tr2.Messages)
	}
}

// --- a partial turn stays detectable, and a broken prefix cache recovers ---

// failingOutputAppendStore wraps a real store.Store and fails exactly the
// AppendItems call finishTurn makes for a turn's own output — the ordinary
// consequence of a pod dying, a connection dropping, or a partition lock
// contending, in the narrow window between the upstream call returning and
// that one write landing. Every other call, including persistInput's own
// earlier AppendItems for the turn's input, passes straight through to the
// real store, so this simulates exactly one failed write on an otherwise
// healthy turn rather than a store that is down entirely.
type failingOutputAppendStore struct {
	store.Store
}

func (f failingOutputAppendStore) AppendItems(ctx context.Context, items []store.Item) error {
	if len(items) > 0 && items[0].Origin == store.OriginOutput {
		return errors.New("simulated: output item append failed")
	}
	return f.Store.AppendItems(ctx, items)
}

// TestFinishTurnLeavesRowInProgressForTheReaperWhenOutputWriteFails is the
// direct evidence for this system's own partial-turn detection guarantee:
// a turn whose output-item write fails must stay in_progress with no
// completed_at, exactly as openTurn left it, and — proven by actually
// calling FailStaleResponses rather than only inspecting the stored status
// string — must be found and retired by the same reaper that already
// exists for a pod that died mid-turn. Stamping the row completed anyway,
// with real usage and a real completed_at, over content that never made it
// into storage would leave FailStaleResponses nothing left to find: a
// gutted turn indistinguishable from a healthy one, forever.
func TestFinishTurnLeavesRowInProgressForTheReaperWhenOutputWriteFails(t *testing.T) {
	db := testpg.Open(t)
	wrapped := failingOutputAppendStore{Store: db.Store}
	s := New(Deps{
		Store: storeHandleFor(wrapped), MaxChainDepth: 50, MaxHistoryItems: 1000,
		PrefixWalkDepth: 50, MaxRequestBytes: testMaxRequestBytes, SnapshotInterval: 10,
	})
	const owner = "owner-persist-reaper-recovery"

	tr := mustOpenTurn(t, s, owner, "b", `{"model":"m","input":"hi"}`)
	outputItem := translate.Item{Type: translate.ItemTypeMessage, Message: &translate.MessageItem{
		Role: translate.ChatRoleAssistant, Content: []translate.ContentPart{translate.NewOutputText("hello back")},
	}}
	assistantMessages := translate.RenderMessages([]translate.HistoryItem{{Item: outputItem}}, translate.RenderOptions{})
	resp := &translate.Response{
		Status: translate.StatusCompleted,
		Usage:  translate.UsageFromChat(&translate.ChatUsage{PromptTokens: 1, CompletionTokens: 1, TotalTokens: 2}),
	}
	s.finishTurn(context.Background(), tr, resp, []translate.Item{outputItem}, assistantMessages)

	got, err := db.Store.GetResponse(context.Background(), owner, tr.ID)
	if err != nil {
		t.Fatalf("GetResponse: %v", err)
	}
	if got.Status != store.StatusInProgress {
		t.Fatalf("Status = %q, want %q: a failed output-item append must leave the row exactly where openTurn left it, not completed", got.Status, store.StatusInProgress)
	}
	if got.CompletedAt != nil {
		t.Fatalf("CompletedAt = %v, want nil", *got.CompletedAt)
	}

	stale, err := db.Store.FailStaleResponses(context.Background(), 0, json.RawMessage(`{"reason":"stale"}`))
	if err != nil {
		t.Fatalf("FailStaleResponses: %v", err)
	}
	found := false
	for _, sr := range stale {
		if sr.ID == tr.ID {
			found = true
		}
	}
	if !found {
		t.Fatalf("FailStaleResponses did not report %q among %d stale responses: the row is not actually reapable", tr.ID, len(stale))
	}

	after, err := db.Store.GetResponse(context.Background(), owner, tr.ID)
	if err != nil {
		t.Fatalf("GetResponse (after reap): %v", err)
	}
	if after.Status != store.StatusFailed {
		t.Fatalf("Status after reap = %q, want %q", after.Status, store.StatusFailed)
	}
}

// TestConversationRecoversPrefixCacheOnTheTurnAfterAnItemsFallback is the
// direct evidence that requiring t.History.FromPrefix in savePrefix's own
// delta condition actually heals a broken cache rather than merely not
// making it worse: tr1 never gets a prefix blob at all (the same "one
// failed write" shape the reaper test above produces through a genuine
// failure, forced here directly so the fallback is unconditional), tr2 is
// therefore served from items and — because it is no longer eligible for
// the delta branch — writes a fresh snapshot of its own, and tr3, opened
// against tr2, must be served from the prefix fast path again: one turn of
// degradation, not a permanent one.
func TestConversationRecoversPrefixCacheOnTheTurnAfterAnItemsFallback(t *testing.T) {
	db := testpg.Open(t)
	s := newPersistTestServer(db, 10)
	const owner = "owner-persist-cache-recovery"

	tr1 := mustOpenTurn(t, s, owner, "b", `{"model":"m","input":"one"}`)
	now := time.Now().UTC()
	if err := db.Store.SetResponseStatus(context.Background(), owner, tr1.ID, store.StatusUpdate{
		Status: store.StatusCompleted, CompletedAt: &now,
	}); err != nil {
		t.Fatalf("SetResponseStatus(tr1): %v", err)
	}

	tr2 := mustOpenTurn(t, s, owner, "b", fmt.Sprintf(`{"model":"m","input":"two","previous_response_id":%q}`, tr1.ID))
	if tr2.History.FromPrefix {
		t.Fatal("tr2.History.FromPrefix = true, want false: no prefix blob was ever written for tr1")
	}
	mustFinishTurn(t, s, tr2, "two-answer")
	blob2, err := db.Store.GetPrefixBlob(context.Background(), tr2.ID)
	if err != nil {
		t.Fatalf("GetPrefixBlob(tr2): %v", err)
	}
	if blob2.Kind != store.BlobSnapshot {
		t.Fatalf("tr2 blob kind = %v, want a fresh snapshot: an items-fallback turn must never write a delta against tr1's own unusable chain", blob2.Kind)
	}

	tr3 := mustOpenTurn(t, s, owner, "b", fmt.Sprintf(`{"model":"m","input":"three","previous_response_id":%q}`, tr2.ID))
	if !tr3.History.FromPrefix {
		t.Fatal("tr3.History.FromPrefix = false, want true: the conversation must recover its prefix cache on the very next turn after tr2's own fresh snapshot")
	}
	if tr3.History.PrefixChainLen != 1 {
		t.Fatalf("tr3.History.PrefixChainLen = %d, want 1 (tr2's own fresh snapshot, walked alone)", tr3.History.PrefixChainLen)
	}
}

// --- duplicate-id row loss and its idempotency counterpart ---

// TestDuplicateInputItemIDInOneBatchIsRejectedNotSilentlyDropped is the
// full-HTTP-path proof that two distinct input items sharing one
// client-supplied id can never be accepted as if only one of them existed:
// a turn that looks whole while its own stored content is silently missing
// is worse than an outright rejection, since nothing about the response
// tells a caller anything went wrong. Asserting the upstream was never even
// called is the strongest form of that: persistInput runs, and fails,
// before BuildChatRequest ever gets a chance to send anything, so a
// regression that let the request through but merely stored both rows
// would still be caught here - by the point that regression could be
// observed, the upstream call this assertion checks would already have
// happened.
func TestDuplicateInputItemIDInOneBatchIsRejectedNotSilentlyDropped(t *testing.T) {
	db := testpg.Open(t)
	up, fake := recordingUpstream(t)
	s := newIntegrationServer(t, db.Store, up)
	h := s.Handler()

	body := fmt.Sprintf(`{"model":%q,"store":true,"input":[`+
		`{"type":"message","id":"msg_dupe","role":"user","content":"FIRST-QUESTION"},`+
		`{"type":"message","id":"msg_dupe","role":"user","content":"SECOND-QUESTION"}]}`,
		fakeupstream.ModelText)

	rec := doJSON(t, h, http.MethodPost, "/v1/responses", body, testBearer)
	if rec.Code == http.StatusOK {
		t.Fatalf("create(duplicate input id) status = %d, want an error status, body=%s", rec.Code, rec.Body.String())
	}
	if fake.RequestCount() != 0 {
		t.Fatalf("fake.RequestCount() = %d, want 0: a duplicate-id batch must be rejected before the upstream is ever called", fake.RequestCount())
	}
}

// prefixBlobRowCount counts every physical row prefix_blobs holds for
// responseID, independent of GetPrefixBlob's own "resolve to the newest
// one" tie-break: this is what a test proving a retried write did NOT
// duplicate a row needs to see, not which single row a reader would
// resolve to.
func prefixBlobRowCount(t *testing.T, db *testpg.DB, responseID string) int {
	t.Helper()
	var n int
	if err := db.Pool.QueryRow(context.Background(),
		"select count(*) from prefix_blobs where response_id = $1", responseID).Scan(&n); err != nil {
		t.Fatalf("count prefix_blobs for %s: %v", responseID, err)
	}
	return n
}

// TestFinishTurnOutputWriteIsIdempotentOnReplayWithTheSameTurn proves
// finishTurn stamps output items with the turn's own deterministic
// t.CreatedAt, not a fresh time.Now() per attempt, so a worker that appends
// output items and then gets rescheduled - the exact case InsertItems' own
// ON CONFLICT (id, created_at) DO NOTHING exists to absorb - replays into
// the SAME primary key the first attempt used. The output item here is
// given an id up front, mirroring what the accumulator itself already does
// before finishTurn ever sees an item (MintID), so this reproduces a
// genuine replay of the SAME translated output rather than two
// independently-minted items that were never going to collide either way.
func TestFinishTurnOutputWriteIsIdempotentOnReplayWithTheSameTurn(t *testing.T) {
	db := testpg.Open(t)
	s := newPersistTestServer(db, 10)
	const owner = "owner-persist-output-idempotent"

	tr := mustOpenTurn(t, s, owner, "b", `{"model":"m","input":"hi"}`)
	outputItem := translate.Item{Type: translate.ItemTypeMessage, Message: &translate.MessageItem{
		Role: translate.ChatRoleAssistant, Content: []translate.ContentPart{translate.NewOutputText("hello back")},
	}}
	outputItem.SetID(ids.Mint(ids.PrefixMessage))
	assistantMessages := translate.RenderMessages([]translate.HistoryItem{{Item: outputItem}}, translate.RenderOptions{})
	resp := &translate.Response{
		Status: translate.StatusCompleted,
		Usage:  translate.UsageFromChat(&translate.ChatUsage{PromptTokens: 1, CompletionTokens: 1, TotalTokens: 2}),
	}

	s.finishTurn(context.Background(), tr, resp, []translate.Item{outputItem}, assistantMessages)
	s.finishTurn(context.Background(), tr, resp, []translate.Item{outputItem}, assistantMessages)

	rows, err := db.Store.ListResponseItems(context.Background(), owner, tr.ID)
	if err != nil {
		t.Fatalf("ListResponseItems: %v", err)
	}
	outputRows := 0
	for _, r := range rows {
		if r.Origin == store.OriginOutput {
			outputRows++
		}
	}
	if outputRows != 1 {
		t.Fatalf("output item rows after two finishTurn calls replaying the same turn = %d, want 1: a replay must not double the turn's own output", outputRows)
	}
}

// TestSavePrefixReplayOfTheSameTurnLeavesExactlyOneBlobRow is savePrefix's
// own half of I44: PutPrefixBlob carries no ON CONFLICT clause at all, so
// making CreatedAt deterministic (t.CreatedAt, not time.Now()) turns a
// retried save into a real, detectable primary-key conflict rather than a
// silent second row — finishTurn's own caller already treats a savePrefix
// failure as best-effort and logs it, so this test looks at what actually
// landed in the table, not merely whether the second call returned an
// error.
func TestSavePrefixReplayOfTheSameTurnLeavesExactlyOneBlobRow(t *testing.T) {
	db := testpg.Open(t)
	s := newPersistTestServer(db, 10)
	const owner = "owner-persist-prefix-idempotent"

	tr := mustOpenTurn(t, s, owner, "b", `{"model":"m","input":"hi"}`)
	assistant := []translate.ChatMessage{{Role: translate.ChatRoleAssistant, Content: jsonStr("hello back")}}

	if err := s.savePrefix(context.Background(), tr, assistant); err != nil {
		t.Fatalf("savePrefix(first write): %v", err)
	}
	if got := prefixBlobRowCount(t, db, tr.ID); got != 1 {
		t.Fatalf("prefix_blobs rows after first savePrefix = %d, want 1", got)
	}

	err := s.savePrefix(context.Background(), tr, assistant)
	if err == nil {
		t.Fatal("savePrefix(replay) = nil error, want the real primary-key conflict a deterministic CreatedAt now produces")
	}
	if !errors.Is(err, store.ErrConflict) {
		t.Fatalf("savePrefix(replay) err = %v, want errors.Is(err, store.ErrConflict)", err)
	}
	if got := prefixBlobRowCount(t, db, tr.ID); got != 1 {
		t.Fatalf("prefix_blobs rows after replayed savePrefix = %d, want still 1: a replay must not duplicate the blob", got)
	}
}

// TestSavePrefixSkipsPrefixReuseRatioOnARootTurn proves a root turn's own
// savePrefix call leaves prefix_reuse_ratio's sample count untouched, and
// that a genuine follow-up turn still moves it. A root turn's
// t.History.ParentResponseID is nil (resolveHistory returns the zero
// resolvedHistory before ever setting it, for a nil previousID), so it has
// no prefix to reuse by construction, not a prefix it failed to reuse -
// recording a 0 for it would read identically to a genuine cache miss on
// the very next histogram bucket a follow-up turn's own miss would land in.
// mustFinishTurn is what actually calls savePrefix here, the same way a
// real request does: finishTurn only writes a prefix blob for a replayable
// outcome, so driving the real completion path is what gives the follow-up
// turn below a root it may legally build history on.
func TestSavePrefixSkipsPrefixReuseRatioOnARootTurn(t *testing.T) {
	db := testpg.Open(t)
	s := newPersistTestServer(db, 10)
	const owner = "owner-persist-prefix-reuse-root"

	root := mustOpenTurn(t, s, owner, "b", `{"model":"m","input":"hi"}`)
	if root.History.ParentResponseID != nil {
		t.Fatalf("root turn's History.ParentResponseID = %v, want nil", root.History.ParentResponseID)
	}

	before := obstest.HistogramCount(t, "prefix_reuse_ratio", nil)
	mustFinishTurn(t, s, root, "hello back")
	if got := obstest.HistogramCount(t, "prefix_reuse_ratio", nil); got != before {
		t.Fatalf("prefix_reuse_ratio count changed from %d to %d after a root turn's own savePrefix, want unchanged: a root turn has nothing to reuse by construction, not a cache miss to record", before, got)
	}

	// A genuine follow-up turn, by contrast, does have a denominator to
	// measure reuse against, and must still be observed.
	followUp := mustOpenTurn(t, s, owner, "b", fmt.Sprintf(`{"model":"m","input":"go on","previous_response_id":%q}`, root.ID))
	if followUp.History.ParentResponseID == nil {
		t.Fatal("follow-up turn's History.ParentResponseID = nil, want the root turn's own id")
	}

	followUpBefore := obstest.HistogramCount(t, "prefix_reuse_ratio", nil)
	mustFinishTurn(t, s, followUp, "still going")
	if got := obstest.HistogramCount(t, "prefix_reuse_ratio", nil); got != followUpBefore+1 {
		t.Fatalf("prefix_reuse_ratio count = %d, want %d: a follow-up turn's own savePrefix must still be observed", got, followUpBefore+1)
	}
}
