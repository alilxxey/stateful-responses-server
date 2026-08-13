//go:build integration

// This file proves the one guarantee a fast client can actually depend on:
// a store:true turn this server tells a client "completed" is durable
// enough, at the moment that answer is sent, to be named as a later turn's
// own previous_response_id with no wait of any kind in between.
// persistTurnOutcomeSync (persist.go) is the mechanism; this file drives it
// end to end against a real Postgres whose own terminal-status write is
// deliberately slow - the shape a saturated connection pool, a slow disk or
// a loaded replica can all produce in production - and proves an
// immediately chained follow-up still succeeds regardless, on both the
// non-streaming and the streaming path.
package api

import (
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

// injectedPersistDelay is long enough that a client racing it - issuing its
// own follow-up request the instant the first one returns - would need a
// genuine wait, not incidental scheduler luck, to observe the delayed write
// having already landed if this server ever let a client see "completed"
// before that write actually ran.
const injectedPersistDelay = 400 * time.Millisecond

// delayedStatusStore wraps a real *store.Postgres and stalls
// SetResponseStatus by delay before letting the real write through: the
// same kind of stall a saturated connection pool, a slow disk or a loaded
// replica can introduce on exactly the write that decides whether a turn
// is durable, reproduced here deterministically rather than waiting for one
// to happen on its own.
type delayedStatusStore struct {
	*store.Postgres
	delay time.Duration
}

func (d delayedStatusStore) SetResponseStatus(ctx context.Context, ownerID, id string, upd store.StatusUpdate) error {
	time.Sleep(d.delay)
	return d.Postgres.SetResponseStatus(ctx, ownerID, id, upd)
}

// TestChainedFollowUpSucceedsDespiteDelayedNonStreamingPersistence drives a
// real, non-streaming store:true create, then issues a second create naming
// the first turn's own id as previous_response_id the instant the first
// call returns - no wait, no retry loop, exactly what a fast production
// client does when it chains turns back to back. persistTurnOutcomeSync
// runs synchronously, on the same goroutine as the request that is about to
// answer "completed", strictly before that answer is written; with
// SetResponseStatus itself stalled by injectedPersistDelay, the first
// request's own wall-clock time absorbs that delay, and the row the second
// request's own history resolution reads back is therefore already durable
// by the time it gets there, regardless of how slow the underlying write
// happened to be.
func TestChainedFollowUpSucceedsDespiteDelayedNonStreamingPersistence(t *testing.T) {
	db := testpg.Open(t)
	st := delayedStatusStore{Postgres: db.Store, delay: injectedPersistDelay}

	fake := fakeupstream.Default()
	up := newFakeUpstream(t, fake.ServeHTTP)
	s := newIntegrationServer(t, st, up)
	h := s.Handler()

	firstBody := fmt.Sprintf(`{"model":%q,"store":true,"input":[{"role":"user","content":"first turn, delayed persistence"}]}`, fakeupstream.ModelText)
	start := time.Now()
	rec1 := doJSON(t, h, http.MethodPost, "/v1/responses", firstBody, testBearer)
	elapsed := time.Since(start)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first turn status = %d, want 200 (body=%s)", rec1.Code, rec1.Body.String())
	}
	if elapsed < injectedPersistDelay {
		t.Fatalf("first turn returned after %s, want at least the injected %s delay: the synchronous write this test depends on did not actually run on the request's own goroutine", elapsed, injectedPersistDelay)
	}
	var resp1 translate.Response
	if err := json.Unmarshal(rec1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("decode first response: %v (body=%s)", err, rec1.Body.String())
	}
	if resp1.Status != translate.StatusCompleted {
		t.Fatalf("first turn status = %q, want %q", resp1.Status, translate.StatusCompleted)
	}

	secondBody := fmt.Sprintf(`{"model":%q,"store":true,"previous_response_id":%q,"input":[{"role":"user","content":"immediate follow-up"}]}`,
		fakeupstream.ModelText, resp1.ID)
	rec2 := doJSON(t, h, http.MethodPost, "/v1/responses", secondBody, testBearer)
	if rec2.Code != http.StatusOK {
		t.Fatalf("chained follow-up status = %d, want 200 (body=%s): a turn this server already told the client completed must be usable as a parent with no wait at all", rec2.Code, rec2.Body.String())
	}
	var resp2 translate.Response
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("decode chained follow-up response: %v (body=%s)", err, rec2.Body.String())
	}
	if resp2.PreviousResponseID == nil || *resp2.PreviousResponseID != resp1.ID {
		t.Fatalf("chained follow-up PreviousResponseID = %v, want %q", resp2.PreviousResponseID, resp1.ID)
	}
	if resp2.Status != translate.StatusCompleted {
		t.Fatalf("chained follow-up status = %q, want %q", resp2.Status, translate.StatusCompleted)
	}
}

// TestChainedFollowUpSucceedsDespiteDelayedStreamingPersistence is the
// streaming sibling of the test above: a client acts on a stream's own
// terminal event and the [DONE] sentinel that follows it, never on the
// handler having merely returned, so this drives the chained follow-up the
// instant the first stream's own HTTP response body has been read to
// completion - the earliest a real streaming client could possibly react -
// against the same delayed SetResponseStatus.
func TestChainedFollowUpSucceedsDespiteDelayedStreamingPersistence(t *testing.T) {
	db := testpg.Open(t)
	st := delayedStatusStore{Postgres: db.Store, delay: injectedPersistDelay}

	fake := fakeupstream.Default()
	up := newFakeUpstream(t, fake.ServeHTTP)
	s := newIntegrationServer(t, st, up)
	h := s.Handler()

	firstBody := fmt.Sprintf(`{"model":%q,"store":true,"stream":true,"input":[{"role":"user","content":"first streaming turn, delayed persistence"}]}`, fakeupstream.ModelText)
	start := time.Now()
	rec1 := doJSON(t, h, http.MethodPost, "/v1/responses", firstBody, testBearer)
	elapsed := time.Since(start)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first stream status = %d, want 200 (body=%s)", rec1.Code, rec1.Body.String())
	}
	if elapsed < injectedPersistDelay {
		t.Fatalf("reading the first stream to completion took %s, want at least the injected %s delay: the synchronous write this test depends on did not run before the terminal event", elapsed, injectedPersistDelay)
	}
	frames := parseSSE(t, rec1.Body.String())
	if len(frames) < 2 {
		t.Fatalf("frames = %v, want at least a terminator and the [DONE] sentinel", frames)
	}
	terminator := frames[len(frames)-2]
	if terminator.Type != translate.EventResponseCompleted {
		t.Fatalf("terminal event type = %q, want %q (types=%v)", terminator.Type, translate.EventResponseCompleted, eventTypes(frames))
	}
	terminal := decodeResponse(t, terminator)

	secondBody := fmt.Sprintf(`{"model":%q,"store":true,"previous_response_id":%q,"input":[{"role":"user","content":"immediate streaming follow-up"}]}`,
		fakeupstream.ModelText, terminal.ID)
	rec2 := doJSON(t, h, http.MethodPost, "/v1/responses", secondBody, testBearer)
	if rec2.Code != http.StatusOK {
		t.Fatalf("chained streaming follow-up status = %d, want 200 (body=%s): a turn this server already told the client completed must be usable as a parent with no wait at all", rec2.Code, rec2.Body.String())
	}
	var resp2 translate.Response
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("decode chained follow-up response: %v (body=%s)", err, rec2.Body.String())
	}
	if resp2.PreviousResponseID == nil || *resp2.PreviousResponseID != terminal.ID {
		t.Fatalf("chained follow-up PreviousResponseID = %v, want %q", resp2.PreviousResponseID, terminal.ID)
	}
	if resp2.Status != translate.StatusCompleted {
		t.Fatalf("chained follow-up status = %q, want %q", resp2.Status, translate.StatusCompleted)
	}
}
