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
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

// disconnectSyncStore wraps a real *store.Postgres and, for the one
// AppendItems call that writes a turn's own OUTPUT items, records which
// response it was called for, signals reached exactly once, and then
// blocks until proceed is closed before delegating to the real write. That
// call site is what persistTurnOutcomeSync reaches only once the upstream
// has already produced everything it is going to produce - the generation
// is over, nothing is left but making it durable - so pausing exactly
// there gives a test a deterministic window in which to disconnect a real
// client without racing the write it means to observe.
type disconnectSyncStore struct {
	*store.Postgres
	reached chan struct{}
	proceed chan struct{}

	mu     sync.Mutex
	once   sync.Once
	respID string
}

func (d *disconnectSyncStore) AppendItems(ctx context.Context, items []store.Item) error {
	if len(items) > 0 && items[0].Origin == store.OriginOutput {
		d.once.Do(func() {
			d.mu.Lock()
			d.respID = items[0].ResponseID
			d.mu.Unlock()
			close(d.reached)
		})
		<-d.proceed
	}
	return d.Postgres.AppendItems(ctx, items)
}

func (d *disconnectSyncStore) respondedID() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.respID
}

// TestCompletedStreamingTurnDurableDespiteRealClientDisconnect is I11's own
// reproduction, proven the way the finding itself was proven: an actual
// client going away mid-stream over a real TCP connection, not a simulated
// cancellation flag threaded in by hand. A real *httptest.Server serves
// srv.Handler() (never httptest.NewRecorder(), whose body is only readable
// after the handler has already returned - see this file's own doc comment
// on why that recorder cannot observe true write ordering), a real
// http.Client issues the streaming create with a context this test
// controls, and fakeupstream.Default's own ModelText scenario produces a
// genuinely complete reply with a real finish_reason. Once the accumulator
// has consumed every chunk and createStreaming's own terminate() reaches
// its synchronous persistTurnOutcomeSync call - the generation is entirely
// done; only making it durable remains - disconnectSyncStore pauses the
// output-item write there, this test cancels the client's own request
// context, and only then releases the write. Before persistTurnOutcomeSync
// detached that write from the caller's own context, pgx would fail it
// with context canceled the moment the connection actually tore down,
// persistTurnOutcomeSync would return an error, its caller would downgrade
// the outcome to failed and - because that downgrade happens on the
// `case replayable:` branch, which deliberately does not retry - the row
// would stay in_progress forever: a client that reconnects and issues GET
// on this exact id would find a turn that looks like it never finished,
// even though the model produced a complete answer and the client was
// billed for it.
func TestCompletedStreamingTurnDurableDespiteRealClientDisconnect(t *testing.T) {
	db := testpg.Open(t)
	st := &disconnectSyncStore{Postgres: db.Store, reached: make(chan struct{}), proceed: make(chan struct{})}

	fake := fakeupstream.Default()
	up := newFakeUpstream(t, fake.ServeHTTP)
	srv := newIntegrationServer(t, st, up)

	hs := httptest.NewServer(srv.Handler())
	t.Cleanup(hs.Close)

	reqCtx, cancelReq := context.WithCancel(context.Background())
	defer cancelReq()

	body := fmt.Sprintf(`{"model":%q,"store":true,"stream":true,"input":[{"role":"user","content":"disconnect durability probe"}]}`, fakeupstream.ModelText)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, hs.URL+"/v1/responses", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+testBearer)

	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			// Expected once this test cancels reqCtx below: the point of
			// this whole goroutine is to observe that cancellation reach
			// the transport, not to treat it as a test failure.
			return
		}
		defer res.Body.Close()
		io.Copy(io.Discard, res.Body)
	}()

	// The generation is genuinely complete at this point: every chunk
	// fakeupstream's own scripted reply carries has already been consumed
	// by the accumulator, and the only thing left before the terminal
	// event reaches the client is this exact store call succeeding.
	select {
	case <-st.reached:
	case <-time.After(10 * time.Second):
		t.Fatal("AppendItems for this turn's own output items was never reached: either the upstream never completed or the store call this test depends on was never made, so this run proves nothing")
	}
	respID := st.respondedID()
	if respID == "" {
		t.Fatal("disconnectSyncStore observed an output-item batch with no response id")
	}

	// A real client going away: cancelling the request's own context tears
	// down the underlying TCP connection the exact way an impatient
	// caller's own client library would, and net/http cancels the
	// handler's own r.Context() from that - independent of whatever the
	// handler happens to be doing at the time, including being blocked
	// inside a store call several layers away from the connection itself.
	cancelReq()
	<-clientDone

	// A generous, bounded margin for that cancellation to actually reach
	// r.Context() before the write below is released: the finding this
	// test reproduces measured the real propagation at microseconds, so
	// this is headroom, not the mechanism itself - persistTurnOutcomeSync's
	// own context detachment is what this test exists to prove, not this
	// sleep.
	time.Sleep(200 * time.Millisecond)

	close(st.proceed)

	waitFor(t, func() bool {
		got, err := db.Store.GetResponse(context.Background(), testOwner, respID)
		return err == nil && got.Status == store.StatusCompleted
	})

	got, err := db.Store.GetResponse(context.Background(), testOwner, respID)
	if err != nil {
		t.Fatalf("GetResponse(%s): %v", respID, err)
	}
	if got.Status != store.StatusCompleted {
		t.Fatalf("stored Status = %q, want %q: a genuinely complete generation must survive its own client disconnecting while the durable write is still in flight", got.Status, store.StatusCompleted)
	}
	if got.CompletedAt == nil {
		t.Fatal("stored CompletedAt is nil for a completed turn")
	}

	items, err := db.Store.ListResponseItems(context.Background(), testOwner, respID)
	if err != nil {
		t.Fatalf("ListResponseItems(%s): %v", respID, err)
	}
	var outputItems int
	for _, it := range items {
		if it.Origin == store.OriginOutput {
			outputItems++
		}
	}
	if outputItems == 0 {
		t.Fatal("no output items stored for a turn recorded as completed: the disconnect must not have silently dropped the generation it interrupted only the write for")
	}
}
