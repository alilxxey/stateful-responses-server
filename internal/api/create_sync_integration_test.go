//go:build integration

// This file proves createSync's own end-to-end guarantee against a real
// Postgres, not a mock: a second turn that names a stored first turn as its
// previous_response_id sends the upstream exactly the first turn's own
// rendered conversation, verbatim, plus its own new input - never a copy of
// the request-building path re-run in isolation, but the actual bytes a real
// fake upstream received from a real HTTP round trip through the real
// handler.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

// productionSnapshotInterval mirrors internal/config's own
// STORE_PREFIX_SNAPSHOT_INTERVAL default. newCreateSyncTestServer (shared
// with the untagged suite) leaves SnapshotInterval at Go's zero value, which
// makes every turn write a full snapshot and never exercises the delta path
// at all; this file uses a realistic value instead so its own replay proof
// covers the reconstruction shape production actually runs from turn 3
// onward, not only the degenerate all-snapshots case.
const productionSnapshotInterval = 8

// newReplayTestServer mirrors newCreateSyncTestServer's own construction
// with one addition: a realistic SnapshotInterval, so a chain of turns
// beyond the first one writes deltas the way a real deployment does.
func newReplayTestServer(t *testing.T, upURL string, st store.Store) *Server {
	t.Helper()
	authenticator, err := auth.NewStatic(map[string]string{goodBearer: "owner-1"})
	if err != nil {
		t.Fatalf("auth.NewStatic: %v", err)
	}
	upClient, err := upstream.New(upstream.Options{
		BaseURL: upURL, APIKeyMode: upstream.APIKeyPassthrough, MaxRetries: 0, Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("upstream.New: %v", err)
	}
	return New(Deps{
		Auth: authenticator, Upstream: upClient, Store: storeHandleFor(st),
		MaxRequestBytes: testMaxRequestBytes, MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50,
		SnapshotInterval: productionSnapshotInterval,
	})
}

// blobKind reads back one response's own stored prefix_blobs.kind directly,
// the ground truth for whether savePrefix actually wrote a snapshot or a
// delta - checked independently of whatever a later turn's replay happens to
// produce, since a correct byte-for-byte render could in principle be
// reached even if every turn wrote a full snapshot (SnapshotInterval simply
// never triggering the delta branch at all), which would prove nothing about
// reconstruction specifically.
func blobKind(t *testing.T, db *testpg.DB, responseID string) store.BlobKind {
	t.Helper()
	var kind int16
	if err := db.Pool.QueryRow(context.Background(),
		"select kind from prefix_blobs where response_id = $1", responseID).Scan(&kind); err != nil {
		t.Fatalf("query prefix_blobs.kind for %s: %v", responseID, err)
	}
	return store.BlobKind(kind)
}

// signalingStore wraps a real *store.Postgres and closes a slot on done the
// moment finishTurn's own actual last write for this outcome returns:
// PutPrefixBlob for a turn whose status historyReplayable allows, since
// savePrefix runs for it, or SetResponseStatus for one it does not, since
// savePrefix - and PutPrefixBlob along with it - never runs at all for a
// turn a follow-up must not be able to inherit a prefix from (see
// finishTurn's own doc comment). Waiting on whichever of the two actually
// fires is therefore waiting for the detached goroutine's entire sequence
// to have landed in Postgres, not merely its first write - which matters
// here specifically because the next turn's own history resolution depends
// on the previous turn's output items (and, on the fast path, its prefix
// blob) already being durable.
type signalingStore struct {
	*store.Postgres
	done chan struct{}
}

func (s *signalingStore) signal() {
	select {
	case s.done <- struct{}{}:
	default:
	}
}

func (s *signalingStore) PutPrefixBlob(ctx context.Context, blob store.PrefixBlob) error {
	err := s.Postgres.PutPrefixBlob(ctx, blob)
	s.signal()
	return err
}

func (s *signalingStore) SetResponseStatus(ctx context.Context, ownerID, id string, upd store.StatusUpdate) error {
	err := s.Postgres.SetResponseStatus(ctx, ownerID, id, upd)
	if !historyReplayable(string(upd.Status)) {
		s.signal()
	}
	return err
}

func (s *signalingStore) waitForFinishTurn(t *testing.T) {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for finishTurn's detached goroutine to finish")
	}
}

// TestCreateSyncSecondTurnReplaysFirstTurnExactlyThroughRealPostgres proves
// the guarantee a stateful conversation depends on, across THREE turns, not
// two: create a turn, wait for it to actually land in Postgres, create a
// second turn referencing it, wait again, then create a third turn
// referencing the second. At productionSnapshotInterval (8), turn 1 writes a
// snapshot and turn 2 writes a DELTA on top of it (PrefixChainLen after turn
// 1 is 1, well under 8) - so turn 3's own history resolution is only
// byte-for-byte correct if snapshot+delta reconstruction actually works, not
// merely if every turn happens to write its own full snapshot. Each turn's
// own upstream request body is compared against an independently rendered
// expectation built directly from translate.RenderMessages/ConcatMessages -
// never against t.Messages or anything else createSync itself computed, and
// never against the fixed assistant answer read back off an earlier turn's
// own response (that would verify the mechanism against itself); "Hello" is
// fakeupstream's own textScenario literal, known ahead of time from
// internal/fakeupstream's own fixture, not derived from the response under
// test.
func TestCreateSyncSecondTurnReplaysFirstTurnExactlyThroughRealPostgres(t *testing.T) {
	db := testpg.Open(t)
	fake, upURL := startFakeUpstream(t)

	st := &signalingStore{Postgres: db.Store, done: make(chan struct{}, 8)}
	s := newReplayTestServer(t, upURL, st)

	const firstQuestion = "What is the capital of France?"
	const secondQuestion = "And what is its population?"
	const thirdQuestion = "Which currency does it use?"
	const scriptedAnswer = "Hello" // fakeupstream's own textScenario fixture, not read off any response.

	firstBody := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":%q}]}`,
		fakeupstream.ModelText, firstQuestion)
	rec1 := serveCreateResponse(s, firstBody)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first turn status = %d, want 200 (body=%s)", rec1.Code, rec1.Body.String())
	}
	var resp1 translate.Response
	if err := json.Unmarshal(rec1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("decode first response: %v", err)
	}
	st.waitForFinishTurn(t)

	secondBody := fmt.Sprintf(`{"model":%q,"store":true,"previous_response_id":%q,"input":[{"role":"user","content":%q}]}`,
		fakeupstream.ModelText, resp1.ID, secondQuestion)
	rec2 := serveCreateResponse(s, secondBody)
	if rec2.Code != http.StatusOK {
		t.Fatalf("second turn status = %d, want 200 (body=%s)", rec2.Code, rec2.Body.String())
	}
	var resp2 translate.Response
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("decode second response: %v", err)
	}
	if resp2.PreviousResponseID == nil || *resp2.PreviousResponseID != resp1.ID {
		t.Fatalf("second response PreviousResponseID = %v, want %q", resp2.PreviousResponseID, resp1.ID)
	}
	st.waitForFinishTurn(t)

	thirdBody := fmt.Sprintf(`{"model":%q,"store":true,"previous_response_id":%q,"input":[{"role":"user","content":%q}]}`,
		fakeupstream.ModelText, resp2.ID, thirdQuestion)
	rec3 := serveCreateResponse(s, thirdBody)
	if rec3.Code != http.StatusOK {
		t.Fatalf("third turn status = %d, want 200 (body=%s)", rec3.Code, rec3.Body.String())
	}
	var resp3 translate.Response
	if err := json.Unmarshal(rec3.Body.Bytes(), &resp3); err != nil {
		t.Fatalf("decode third response: %v", err)
	}
	if resp3.PreviousResponseID == nil || *resp3.PreviousResponseID != resp2.ID {
		t.Fatalf("third response PreviousResponseID = %v, want %q", resp3.PreviousResponseID, resp2.ID)
	}

	requests := fake.Requests()
	if len(requests) != 3 {
		t.Fatalf("fake upstream received %d requests, want 3", len(requests))
	}

	decodeSentMessages := func(body json.RawMessage) []translate.ChatMessage {
		t.Helper()
		var sent struct {
			Messages []translate.ChatMessage `json:"messages"`
		}
		if err := json.Unmarshal(body, &sent); err != nil {
			t.Fatalf("decode upstream request body: %v (raw=%s)", err, body)
		}
		return sent.Messages
	}
	assertMessagesEqual := func(label string, want, got []translate.ChatMessage) {
		t.Helper()
		wantBytes, err := translate.MarshalMessages(want)
		if err != nil {
			t.Fatalf("marshal expected messages for %s: %v", label, err)
		}
		gotBytes, err := translate.MarshalMessages(got)
		if err != nil {
			t.Fatalf("marshal sent messages for %s: %v", label, err)
		}
		if !bytes.Equal(wantBytes, gotBytes) {
			t.Fatalf("%s's own upstream request body carried messages\n  got:  %s\nwant exactly:\n  want: %s",
				label, gotBytes, wantBytes)
		}
	}

	firstTurnRendered := translate.RenderMessages([]translate.HistoryItem{
		{Item: fxMsg(translate.ChatRoleUser, firstQuestion)},
		{Item: fxMsg(translate.ChatRoleAssistant, scriptedAnswer)},
	}, translate.RenderOptions{})
	secondTurnOwnRendered := translate.RenderMessages([]translate.HistoryItem{
		{Item: fxMsg(translate.ChatRoleUser, secondQuestion)},
		{Item: fxMsg(translate.ChatRoleAssistant, scriptedAnswer)},
	}, translate.RenderOptions{})
	thirdTurnOwnInput := translate.RenderMessages([]translate.HistoryItem{
		{Item: fxMsg(translate.ChatRoleUser, thirdQuestion)},
	}, translate.RenderOptions{})

	assertMessagesEqual("the second turn", translate.ConcatMessages(firstTurnRendered,
		translate.RenderMessages([]translate.HistoryItem{{Item: fxMsg(translate.ChatRoleUser, secondQuestion)}}, translate.RenderOptions{})),
		decodeSentMessages(requests[1].Body))

	wantThird := translate.ConcatMessages(translate.ConcatMessages(firstTurnRendered, secondTurnOwnRendered), thirdTurnOwnInput)
	assertMessagesEqual("the third turn", wantThird, decodeSentMessages(requests[2].Body))

	// Ground truth for WHY the third turn's render is correct, not merely
	// THAT it is: turn 1 must have written a snapshot and turn 2 a delta -
	// the shape production actually runs from turn 3 onward - rather than
	// every turn happening to write a full snapshot, which would make the
	// byte-for-byte match above true for a reason unrelated to
	// reconstruction at all.
	if got := blobKind(t, db, resp1.ID); got != store.BlobSnapshot {
		t.Fatalf("first turn's own prefix_blobs.kind = %v, want BlobSnapshot (%v): a root turn always snapshots", got, store.BlobSnapshot)
	}
	if got := blobKind(t, db, resp2.ID); got != store.BlobDelta {
		t.Fatalf("second turn's own prefix_blobs.kind = %v, want BlobDelta (%v): with SnapshotInterval=%d and a chain length of 1, this turn must write a delta, or turn 3's replay above is not actually exercising reconstruction",
			got, store.BlobDelta, productionSnapshotInterval)
	}

	// Independent confirmation from Postgres itself, not only from the
	// upstream request body: the first turn's row reads back completed,
	// with the input item durably stored under it.
	stored1, err := db.Store.GetResponse(context.Background(), "owner-1", resp1.ID)
	if err != nil {
		t.Fatalf("GetResponse(first turn): %v", err)
	}
	if stored1.Status != store.StatusCompleted {
		t.Fatalf("first turn stored Status = %q, want %q", stored1.Status, store.StatusCompleted)
	}
	items1, err := db.Store.ListResponseItems(context.Background(), "owner-1", resp1.ID)
	if err != nil {
		t.Fatalf("ListResponseItems(first turn): %v", err)
	}
	if len(items1) != 2 {
		t.Fatalf("first turn stored %d items, want 2 (one input, one output)", len(items1))
	}
}

// TestCreateSyncUpstreamFailureLeavesRealPostgresRowFailedNotCompleted is the
// failure-side counterpart of the replay test above, against the same real
// store: a client that receives an error must never find that turn's row
// reading back as completed, and must not find it stuck in_progress either -
// createSync's own contract is to mark it failed, with the classified error
// attached, through the same finishTurn machinery the success path uses.
func TestCreateSyncUpstreamFailureLeavesRealPostgresRowFailedNotCompleted(t *testing.T) {
	db := testpg.Open(t)
	upURL := newSingleStepFakeUpstream(t, "integration-always-503", fakeupstream.Step{
		Status:     http.StatusServiceUnavailable,
		StatusBody: `{"error":{"message":"backend down","type":"server_error","code":"server_error"}}`,
	})

	st := &signalingStore{Postgres: db.Store, done: make(chan struct{}, 8)}
	s := newCreateSyncTestServer(t, upURL, 0, st)

	body := `{"model":"integration-always-503","store":true,"input":[{"role":"user","content":"hello"}]}`
	rec := serveCreateResponse(s, body)
	assertErrorEnvelope(t, rec, http.StatusServiceUnavailable, ErrorTypeServer, CodeServerError,
		"The server had an error while processing your request.", "")

	st.waitForFinishTurn(t)

	// The response id never reached the client, so it is recovered the same
	// way any reader of this table would: the one in_progress-turned-failed
	// row this owner has.
	rows, err := db.Pool.Query(context.Background(),
		"select id, status, error, completed_at from responses where owner_id = $1", "owner-1")
	if err != nil {
		t.Fatalf("query responses: %v", err)
	}
	defer rows.Close()

	var found int
	for rows.Next() {
		var id string
		var status store.Status
		var errRaw []byte
		var completedAt *time.Time
		if err := rows.Scan(&id, &status, &errRaw, &completedAt); err != nil {
			t.Fatalf("scan row: %v", err)
		}
		found++
		if status != store.StatusFailed {
			t.Fatalf("row %s Status = %q, want %q: a client that got an error must not see this turn recorded as completed", id, status, store.StatusFailed)
		}
		if completedAt == nil {
			t.Fatalf("row %s CompletedAt = nil, want a real completion time", id)
		}
		var errObj translate.ResponseError
		if err := json.Unmarshal(errRaw, &errObj); err != nil {
			t.Fatalf("decode stored error for row %s: %v (raw=%s)", id, err, errRaw)
		}
		if errObj.Code != translate.CodeServerError {
			t.Fatalf("row %s stored error.code = %q, want %q", id, errObj.Code, translate.CodeServerError)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate rows: %v", err)
	}
	if found != 1 {
		t.Fatalf("found %d rows for owner-1, want exactly 1", found)
	}
}

// TestCreateSyncMalformedInputArrayEntryLeavesNoOrphanedRow proves the worst
// consequence of a malformed input array entry is actually closed against a
// real Postgres, not merely that decodeCreate returns an error in
// isolation: a null entry in the input array is now rejected before
// openTurn ever runs, so - unlike the upstream-failure case above, which
// still leaves a real (correctly failed) row - this owner's responses table
// stays completely empty. The upstream base URL deliberately points nowhere
// reachable, so a regression that let this request reach the upstream call
// would fail loudly with a connection error rather than silently
// succeeding.
func TestCreateSyncMalformedInputArrayEntryLeavesNoOrphanedRow(t *testing.T) {
	db := testpg.Open(t)
	s := newCreateSyncTestServer(t, "http://127.0.0.1:1/unreachable", 0, db.Store)

	body := `{"model":"m","store":true,"input":[{"role":"user","content":"hello"}, null]}`
	rec := serveCreateResponse(s, body)
	assertErrorEnvelope(t, rec, http.StatusBadRequest, ErrorTypeInvalidRequest, "",
		"Invalid parameter: 'input[1]'. Array entry must be an object.", "input[1]")

	rows, err := db.Pool.Query(context.Background(), "select id from responses where owner_id = $1", "owner-1")
	if err != nil {
		t.Fatalf("query responses: %v", err)
	}
	defer rows.Close()
	var found int
	for rows.Next() {
		found++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate rows: %v", err)
	}
	if found != 0 {
		t.Fatalf("found %d rows for owner-1, want 0: a malformed array entry must be rejected before any row is written", found)
	}
}

// TestCreateSyncResolvedModelSurvivesRealPostgresRoundTrip closes the loop
// TestCreateSyncEchoesUpstreamResolvedModelNotRequested only proves at the
// store-interface level: against a real Postgres, a request naming an
// alias whose scripted upstream answers with a different, concrete model
// must show that RESOLVED name on a later GET, not the alias CreateResponse
// stamped into the row before the upstream call ever ran.
func TestCreateSyncResolvedModelSurvivesRealPostgresRoundTrip(t *testing.T) {
	db := testpg.Open(t)
	const requested = "team-alias-pg"
	const resolved = "concrete-model-pg-3"
	upURL := newSingleStepFakeUpstream(t, requested, fakeupstream.Step{
		Completion: fmt.Sprintf(`{"id":"x","object":"chat.completion","model":%q,`+
			`"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`, resolved),
	})
	s := newCreateSyncTestServer(t, upURL, 0, db.Store)

	rec := serveCreateResponse(s, fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":"hi"}]}`, requested))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var created translate.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	if created.Model != resolved {
		t.Fatalf("create response Model = %q, want the upstream-resolved %q", created.Model, resolved)
	}

	// The row CreateResponse wrote, before the upstream call ran, still
	// holds the client's own requested alias - polling until it differs
	// would be waiting on the wrong write, so this reads it directly rather
	// than through the retry the GET below already provides.
	var rowModel string
	if err := db.Pool.QueryRow(context.Background(),
		"select model from responses where id = $1", created.ID).Scan(&rowModel); err != nil {
		t.Fatalf("query stored model: %v", err)
	}
	if rowModel != resolved {
		t.Fatalf("stored responses.model = %q, want the settled, resolved %q: the terminal status write must overwrite CreateResponse's own alias", rowModel, resolved)
	}

	get := doJSON(t, s.Handler(), http.MethodGet, "/v1/responses/"+created.ID, "", goodBearer)
	if get.Code != http.StatusOK {
		t.Fatalf("get status = %d, want 200 (body=%s)", get.Code, get.Body.String())
	}
	var fetched translate.Response
	if err := json.Unmarshal(get.Body.Bytes(), &fetched); err != nil {
		t.Fatalf("decode get response: %v", err)
	}
	if fetched.Model != resolved {
		t.Fatalf("GET response Model = %q, want the upstream-resolved %q, not the requested alias %q", fetched.Model, resolved, requested)
	}
}
