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

	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
)

// signalingStore wraps a real *store.Postgres and closes a slot on done the
// moment PutPrefixBlob returns - finishTurn's own LAST step (see its doc
// comment: item write, usage, terminal status, then savePrefix) on both the
// success and the failure path alike, since finishTurn runs savePrefix
// regardless of contentWritten. Waiting on that one signal is therefore
// waiting for the detached goroutine's entire sequence to have landed in
// Postgres, not merely its first write - which matters here specifically
// because the next turn's own history resolution depends on the previous
// turn's output items (and, on the fast path, its prefix blob) already
// being durable.
type signalingStore struct {
	*store.Postgres
	done chan struct{}
}

func (s *signalingStore) PutPrefixBlob(ctx context.Context, blob store.PrefixBlob) error {
	err := s.Postgres.PutPrefixBlob(ctx, blob)
	select {
	case s.done <- struct{}{}:
	default:
	}
	return err
}

func (s *signalingStore) waitForFinishTurn(t *testing.T) {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for finishTurn's detached goroutine to finish (savePrefix never ran)")
	}
}

// TestCreateSyncSecondTurnReplaysFirstTurnExactlyThroughRealPostgres proves
// the guarantee a stateful conversation depends on: create a turn, wait for
// it to actually land in Postgres, create a second turn referencing it, and
// compare the SECOND call's own upstream request body against an
// independently rendered expectation built directly from
// translate.RenderMessages/ConcatMessages - never against t.Messages or
// anything else createSync itself computed, and never against the fixed
// assistant answer read back off the first turn's own response (that would
// verify the mechanism against itself); "Hello" is fakeupstream's own
// textScenario literal, known ahead of time from internal/fakeupstream's own
// fixture, not derived from the response under test.
func TestCreateSyncSecondTurnReplaysFirstTurnExactlyThroughRealPostgres(t *testing.T) {
	db := testpg.Open(t)
	fake, upURL := startFakeUpstream(t)

	st := &signalingStore{Postgres: db.Store, done: make(chan struct{}, 8)}
	s := newCreateSyncTestServer(t, upURL, 0, st)

	const firstQuestion = "What is the capital of France?"
	const secondQuestion = "And what is its population?"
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

	requests := fake.Requests()
	if len(requests) != 2 {
		t.Fatalf("fake upstream received %d requests, want 2", len(requests))
	}

	var sentSecond struct {
		Messages []translate.ChatMessage `json:"messages"`
	}
	if err := json.Unmarshal(requests[1].Body, &sentSecond); err != nil {
		t.Fatalf("decode second upstream request body: %v (raw=%s)", err, requests[1].Body)
	}

	firstTurnRendered := translate.RenderMessages([]translate.HistoryItem{
		{Item: fxMsg(translate.ChatRoleUser, firstQuestion)},
		{Item: fxMsg(translate.ChatRoleAssistant, scriptedAnswer)},
	}, translate.RenderOptions{})
	secondTurnOwnInput := translate.RenderMessages([]translate.HistoryItem{
		{Item: fxMsg(translate.ChatRoleUser, secondQuestion)},
	}, translate.RenderOptions{})
	wantMessages := translate.ConcatMessages(firstTurnRendered, secondTurnOwnInput)

	wantBytes, err := translate.MarshalMessages(wantMessages)
	if err != nil {
		t.Fatalf("marshal expected messages: %v", err)
	}
	gotBytes, err := translate.MarshalMessages(sentSecond.Messages)
	if err != nil {
		t.Fatalf("marshal sent messages: %v", err)
	}
	if !bytes.Equal(wantBytes, gotBytes) {
		t.Fatalf("second turn's own upstream request body carried messages\n  got:  %s\nwant exactly (the first turn rendered, plus this turn's own new input):\n  want: %s",
			gotBytes, wantBytes)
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
