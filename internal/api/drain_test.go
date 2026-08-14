//go:build integration

// This file is the one place the whole point of a graceful rollout gets
// checked end to end: a stream genuinely mid-flight when the shutdown
// signal lands must still reach its own terminator and the sentinel, a
// request that arrives after that signal must never be admitted only to be
// abandoned later, and Streams().Drain must actually report what is left
// running once its own deadline runs out rather than merely draining the
// easy case where nothing was ever truly stuck.
//
// Every stalling upstream here is built with fakeupstream's own Timing
// field (HoldAfter released by a channel), never a hand-rolled handler
// blocking on its own channel read: that is exactly the facility
// fakeupstream was extended with so this file would not have to duplicate
// the hold/Close/context-cancellation races that package's own tests
// already cover once, generically, for every caller.
package api

import (
	"bytes"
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
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
)

// holdAfter is the address-of-a-literal helper Timing.HoldAfter needs
// (mirroring fakeupstream's own unexported holdAt, unreachable from this
// package): a nil HoldAfter means no hold at all, so a caller that wants
// one has to hand in a real pointer.
func holdAfter(n int) *int { return &n }

// chatChunkJSON renders one bare chat.completion.chunk envelope - exactly
// the shape fakeupstream's own Step.Chunks expects, which it wraps in
// "data: "+...+"\n\n" itself - by marshalling the real wire types
// internal/translate already declares, rather than typing the envelope out
// by hand. fakeupstream.TextChunk renders the same content one layer
// further along (already wrapped as "data: "+chunk+"\n\n" for a caller
// writing straight to a http.ResponseWriter, per its own doc comment) and so
// cannot populate Step.Chunks without stripping that wrapping back off;
// building the envelope directly through translate's own types is the more
// direct route to the exact shape this file actually needs.
func chatChunkJSON(t testing.TB, delta translate.ChatDelta) string {
	t.Helper()
	b, err := json.Marshal(translate.ChatChunk{
		Object:  "chat.completion.chunk",
		Choices: []translate.ChatChoice{{Delta: &delta}},
	})
	if err != nil {
		t.Fatalf("chatChunkJSON: %v", err)
	}
	return string(b)
}

// syncBuffer is an io.Writer safe to poll from a different goroutine than
// the one writing to it, unlike a bare *bytes.Buffer (which is what
// httptest.ResponseRecorder holds its own body in): a test goroutine
// polling a still-open stream's body while a second goroutine keeps writing
// to that same buffer is a real data race, caught by -race the moment a
// write and a read land at the same instant.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// startHeldStream drives one real streaming create against model over a
// genuine HTTP connection to srv's own handler - not an in-process
// httptest.ResponseRecorder driven from a second goroutine, for
// syncBuffer's own reason - and returns the response body, streamed into a
// *syncBuffer safe for the caller to poll as it arrives, plus a channel
// closed once the whole response has been read to EOF. The caller owns
// release and is responsible for closing it (directly or via t.Cleanup) so
// the read this starts is never left blocked past the end of the test.
func startHeldStream(t testing.TB, srv *Server, model string) (out *syncBuffer, done chan struct{}) {
	t.Helper()
	hs := httptest.NewServer(srv.Handler())
	t.Cleanup(hs.Close)

	out = &syncBuffer{}
	done = make(chan struct{})
	go func() {
		defer close(done)
		body := fmt.Sprintf(`{"model":%q,"input":"hi","store":false,"stream":true}`, model)
		req, err := http.NewRequest(http.MethodPost, hs.URL+"/v1/responses", strings.NewReader(body))
		if err != nil {
			t.Errorf("startHeldStream: build request: %v", err)
			return
		}
		req.Header.Set("Authorization", "Bearer "+testBearer)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Errorf("startHeldStream: request: %v", err)
			return
		}
		defer res.Body.Close()
		if _, err := io.Copy(out, res.Body); err != nil {
			t.Errorf("startHeldStream: read response body: %v", err)
		}
	}()
	return out, done
}

// TestShutdownStillTerminatesLiveStream is the guarantee this whole task
// exists to prove: a stream already open when BeginShutdown runs is left
// alone by it, finishes on its own once the upstream that was holding it
// goes quiet, and Streams().Drain - called with the same bounded ctx
// cmd/server's own run gives it - reports zero abandoned, exactly as it
// must for a stream that genuinely finished inside the deadline.
//
// The hazard this guards against is a drain that only looks correct
// because the stream had already finished before the signal arrived: the
// request here is proven genuinely mid-flight by waiting for a real content
// delta - translated from an upstream chunk that has already crossed the
// wire, through the accumulator, into this recorder's own body - not
// merely response.created, which createStreaming writes before it has even
// dialled the upstream. Both the handler goroutine and the body are checked
// to still be incomplete at the instant BeginShutdown runs, and only then
// does the upstream's own hold get released - after Drain is already
// polling - so the ordering is real, not assumed.
func TestShutdownStillTerminatesLiveStream(t *testing.T) {
	release := make(chan struct{})
	fake := fakeupstream.New()
	fake.Register(fakeupstream.ModelText, fakeupstream.Scenario{Steps: []fakeupstream.Step{{
		Status: http.StatusOK,
		Chunks: []string{
			chatChunkJSON(t, translate.ChatDelta{Role: "assistant"}),
			chatChunkJSON(t, translate.ChatDelta{Content: "partial"}),
		},
		Timing: &fakeupstream.Timing{HoldAfter: holdAfter(2), Release: release},
	}}})
	up := newFakeUpstream(t, fake.ServeHTTP)

	before := obstest.CounterValue(t, "streams_unterminated_total", nil)
	srv := newIntegrationServer(t, nil, up)

	out, done := startHeldStream(t, srv, fakeupstream.ModelText)

	waitFor(t, func() bool {
		return strings.Contains(out.String(), translate.EventOutputTextDelta)
	})

	select {
	case <-done:
		t.Fatal("createStreaming already returned before the shutdown signal was even sent: this run proves nothing about draining a live stream")
	default:
	}
	if strings.Contains(out.String(), "[DONE]") {
		t.Fatal("the sentinel already reached the body before shutdown was signalled: this run cannot tell a genuine drain from a lucky race")
	}

	srv.BeginShutdown()

	drainCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	drainResult := make(chan int64, 1)
	go func() { drainResult <- srv.Streams().Drain(drainCtx) }()

	// Released only now, with the signal already landed and Drain already
	// polling: the upstream going quiet here is what a pod being drained
	// mid-reply looks like on the wire.
	close(release)

	<-done
	if abandoned := <-drainResult; abandoned != 0 {
		t.Fatalf("Streams().Drain reported %d abandoned stream(s) for one that finished on its own well inside the drain deadline, want 0", abandoned)
	}

	frames := parseSSE(t, out.String())
	assertStreamContract(t, frames)

	// Ground truth that the upstream connection genuinely broke mid-reply
	// rather than reaching a clean stop=finish_reason: without this, a
	// mutant that made the accumulator treat a silently-closed connection
	// as a normal finish would still satisfy assertStreamContract above,
	// since "completed" is just as valid a terminator type as "failed" is.
	terminator := frames[len(frames)-2]
	if terminator.Type != translate.EventResponseFailed {
		t.Fatalf("terminator type = %q, want %q: the held connection must be reported as a broken stream, not a clean finish", terminator.Type, translate.EventResponseFailed)
	}

	if got := obstest.CounterValue(t, "streams_unterminated_total", nil); got != before {
		t.Fatalf("a drained stream reached a real terminator, so streams_unterminated_total must not move: %v -> %v", before, got)
	}
}

// TestReadinessFlipsBeforeDrainCompletes proves BeginShutdown's readiness
// effect is synchronous and immediate: /readyz already answers 503 the
// instant it returns, never only once whatever drain a caller goes on to
// run separately has finished.
//
// Deps.Readiness is built and marked healthy here rather than left to
// New's own default: a *Server whose Readiness was never marked healthy in
// the first place already answers 503 at /readyz before BeginShutdown ever
// runs, which would make this test pass whether or not BeginShutdown
// touches readiness at all. Checking /readyz a first time, before
// BeginShutdown, is what rules that out - it must read 200, proving the
// object really did start healthy - before the same check after
// BeginShutdown means anything.
func TestReadinessFlipsBeforeDrainCompletes(t *testing.T) {
	readiness := obs.NewReadiness()
	readiness.Set(true)
	srv := New(Deps{
		Logger: testLogger(t), Auth: testAuth(t), Store: storeHandleFor(nil),
		Upstream:        newFakeUpstream(t, fakeupstream.Default().ServeHTTP),
		Readiness:       readiness,
		MaxRequestBytes: 8 << 20, SnapshotInterval: productionSnapshotInterval,
		MaxChainDepth: defaultMaxChainDepth, MaxHistoryItems: defaultMaxHistoryItems, PrefixWalkDepth: defaultPrefixWalkDepth,
	})

	before := httptest.NewRecorder()
	srv.AdminHandler().ServeHTTP(before, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if before.Code != http.StatusOK {
		t.Fatalf("readyz before shutdown = %d, want %d: readiness must start genuinely healthy for the flip this test proves to mean anything", before.Code, http.StatusOK)
	}

	srv.BeginShutdown()

	after := httptest.NewRecorder()
	srv.AdminHandler().ServeHTTP(after, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if after.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz during drain = %d, want %d: a pod still advertising ready keeps receiving new streams it cannot finish", after.Code, http.StatusServiceUnavailable)
	}
}

// TestCreateResponseRefusedAfterShutdownBegins proves a request that
// arrives once BeginShutdown has run is refused outright, with a real error
// body a client can act on, not admitted and then left to race the drain
// deadline. fake.RequestCount and Streams().Active are both checked at zero
// afterward - not merely that the status code was some 5xx - since a
// refusal that still dialled the upstream or still held a stream slot before
// failing would be exactly the accept-then-kill shape this exists to rule
// out.
//
// A valid bearer and a valid body alone cannot tell "refused before auth"
// from "refused after auth": both produce the same 503 when the request
// itself has nothing else wrong with it. The invalid-credentials and
// unparseable-body cases below are what actually pin the gate's position:
// if it ever ran after ownerFor or decodeCreate instead of before, these
// two would come back 401 or 400 - the ordinary error for the thing wrong
// with them - rather than the shutdown refusal, which is exactly the
// wasted auth/decode work and the masked "come back later" signal
// shutdownGate's own doc comment says running first avoids.
func TestCreateResponseRefusedAfterShutdownBegins(t *testing.T) {
	fake := fakeupstream.Default()
	up := newFakeUpstream(t, fake.ServeHTTP)
	srv := newIntegrationServer(t, nil, up)
	srv.BeginShutdown()

	validBody := fmt.Sprintf(`{"model":%q,"input":"hi","store":false,"stream":true}`, fakeupstream.ModelText)

	cases := []struct {
		name   string
		bearer string
		body   string
	}{
		{"valid credentials and body", testBearer, validBody},
		{"credentials no owner resolves", "bearer-nobody-ever-registered", validBody},
		{"body is not valid json", testBearer, `{"model":`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doJSON(t, srv.Handler(), http.MethodPost, "/v1/responses", tc.body, tc.bearer)

			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want %d (body=%s): the shutdown gate must run before auth and body decoding, so whatever else is wrong with this request never gets the chance to answer first",
					rec.Code, http.StatusServiceUnavailable, rec.Body.String())
			}
			if got := rec.Header().Get("Retry-After"); got != "5" {
				t.Fatalf("Retry-After header = %q, want %q", got, "5")
			}

			var env ErrorEnvelope
			if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
				t.Fatalf("decode error envelope: %v (body=%s)", err, rec.Body.String())
			}
			if env.Error.Type != ErrorTypeServer {
				t.Fatalf("error.type = %q, want %q", env.Error.Type, ErrorTypeServer)
			}
			if env.Error.Code == nil || *env.Error.Code != CodeServerError {
				t.Fatalf("error.code = %v, want %q", env.Error.Code, CodeServerError)
			}
			if env.Error.Message == "" {
				t.Fatal("error.message is empty: a caller refused during shutdown still needs a real reason, not a blank one")
			}
		})
	}

	if got := fake.RequestCount(); got != 0 {
		t.Fatalf("fake upstream RequestCount() = %d, want 0: a cleanly refused request must never reach the upstream", got)
	}
	if got := srv.Streams().Active(); got != 0 {
		t.Fatalf("Streams().Active() = %d, want 0: a refused request must never acquire a stream slot", got)
	}
}

// TestStreamsDrainReportsAbandonedStreamStillOpenAtDeadline drives a real
// stream through the real handler and the real StreamGate, holds it open
// with fakeupstream's own Timing/Release past a short drain deadline on
// purpose, and checks Drain reports it abandoned - the other half of
// TestShutdownStillTerminatesLiveStream's own proof, and the one that
// exercises the actual production call (Streams().Drain, the same method
// cmd/server's own run calls) against a stream that genuinely never
// finishes in time, rather than only ever exercising the path where
// everything happens to complete first.
func TestStreamsDrainReportsAbandonedStreamStillOpenAtDeadline(t *testing.T) {
	release := make(chan struct{})
	fake := fakeupstream.New()
	fake.Register(fakeupstream.ModelText, fakeupstream.Scenario{Steps: []fakeupstream.Step{{
		Status: http.StatusOK,
		Chunks: []string{chatChunkJSON(t, translate.ChatDelta{Role: "assistant"})},
		Timing: &fakeupstream.Timing{HoldAfter: holdAfter(1), Release: release},
	}}})
	up := newFakeUpstream(t, fake.ServeHTTP)
	srv := newIntegrationServer(t, nil, up)

	_, done := startHeldStream(t, srv, fakeupstream.ModelText)
	// Always released, however the assertions below turn out, so this
	// held connection can never wedge a later test in the same binary.
	defer func() {
		close(release)
		<-done
	}()

	waitFor(t, func() bool { return srv.Streams().Active() == 1 })

	srv.BeginShutdown()
	shortCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	abandoned := srv.Streams().Drain(shortCtx)
	if abandoned != 1 {
		t.Fatalf("Streams().Drain at a deadline against one genuinely still-open stream = %d, want 1", abandoned)
	}

	select {
	case <-done:
		t.Fatal("createStreaming already returned before Drain's own deadline expired: the abandonment this test claims to prove never actually happened")
	default:
	}
}

// drainOrderStore delays SetResponseStatus by a fixed, generous window -
// long enough for this test's own drain goroutine to start polling while
// persistTurnOutcomeSync's synchronous write is still in flight, well
// before the stream's own gate slot is released - and then blocks
// PutPrefixBlob, the write schedulePersist goes on to launch once
// persistTurnOutcomeSync has succeeded, until released. The two together
// give a test a genuinely mid-flight stream (StreamGate slot still held)
// immediately followed by a genuinely mid-flight detached persistence
// goroutine (PutPrefixBlob still blocked), each observable rather than
// assumed.
type drainOrderStore struct {
	*store.Postgres
	statusDelay time.Duration
	blobReached chan struct{}
	blobRelease chan struct{}
	once        sync.Once
}

func (d *drainOrderStore) SetResponseStatus(ctx context.Context, ownerID, id string, upd store.StatusUpdate) error {
	time.Sleep(d.statusDelay)
	return d.Postgres.SetResponseStatus(ctx, ownerID, id, upd)
}

func (d *drainOrderStore) PutPrefixBlob(ctx context.Context, blob store.PrefixBlob) error {
	d.once.Do(func() { close(d.blobReached) })
	<-d.blobRelease
	return d.Postgres.PutPrefixBlob(ctx, blob)
}

// TestShutdownDrainsStreamsBeforePersistenceSoScheduledWorkIsObserved is
// I13/I20's own reproduction: a stream is a PRODUCER of detached
// persistence work, not an unrelated concern that merely shares a drain
// deadline with it - terminate() calls schedulePersist while the stream
// still holds its own gate slot, so persistence a still-finishing stream
// is ABOUT to schedule cannot be told apart, by a drain that samples too
// early, from persistence that will never be scheduled at all. This drains
// streams and persistence in exactly the sequence cmd/server's own run()
// now composes them - one goroutine, streams first, persistence bounded by
// whatever remains of the shared drainCtx afterward - against a stream
// genuinely still open when the drain starts and a detached savePrefix
// goroutine genuinely still running (PutPrefixBlob blocked) once it stops
// being open, and requires both facts to be independently proven, not
// merely the final counts to come out zero: a drain that sampled
// persistence before it was ever scheduled would ALSO report zero
// abandoned, for the wrong reason entirely, so the meaningful assertion is
// that the drain pair provably cannot finish before the still-running
// goroutine this test controls is released.
func TestShutdownDrainsStreamsBeforePersistenceSoScheduledWorkIsObserved(t *testing.T) {
	db := testpg.Open(t)
	st := &drainOrderStore{
		Postgres:    db.Store,
		statusDelay: 500 * time.Millisecond,
		blobReached: make(chan struct{}),
		blobRelease: make(chan struct{}),
	}
	up := newFakeUpstream(t, fakeupstream.Default().ServeHTTP)
	srv := newIntegrationServer(t, st, up)

	hs := httptest.NewServer(srv.Handler())
	t.Cleanup(hs.Close)

	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		body := fmt.Sprintf(`{"model":%q,"store":true,"stream":true,"input":[{"role":"user","content":"drain order probe"}]}`, fakeupstream.ModelText)
		req, err := http.NewRequest(http.MethodPost, hs.URL+"/v1/responses", strings.NewReader(body))
		if err != nil {
			t.Errorf("build request: %v", err)
			return
		}
		req.Header.Set("Authorization", "Bearer "+testBearer)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Errorf("request: %v", err)
			return
		}
		defer res.Body.Close()
		io.Copy(io.Discard, res.Body)
	}()

	// The stream's own gate slot cannot be released until persistTurnOutcomeSync's
	// synchronous SetResponseStatus call returns, and that is deliberately
	// stalled by statusDelay above: this is guaranteed to observe the
	// stream still genuinely open, not merely likely to.
	waitFor(t, func() bool { return srv.Streams().Active() == 1 })

	srv.BeginShutdown()

	drainCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	type drainResult struct{ streams, persist int64 }
	resultCh := make(chan drainResult, 1)
	go func() {
		// Exactly cmd/server's own composition: persistence is drained only
		// once streams have been, both against the one shared budget.
		var r drainResult
		r.streams = srv.Streams().Drain(drainCtx)
		r.persist = srv.DrainPersistence(drainCtx)
		resultCh <- r
	}()

	select {
	case <-st.blobReached:
	case <-time.After(5 * time.Second):
		t.Fatal("PutPrefixBlob was never reached: schedulePersist never ran, so this test proves nothing about draining it")
	}

	// At the exact instant the detached goroutine has reached its own
	// store call and blocked there, persist.active is provably still
	// nonzero (PutPrefixBlob has not returned), so DrainPersistence cannot
	// have sampled active<=0 yet under any correct implementation; the
	// drain pair above can therefore not have finished. A composition that
	// samples persistence before streams have been drained could reach
	// this same instant having already returned 0 abandoned - for a
	// stream not yet even released - which is exactly the false "nothing
	// to wait for" this test exists to rule out.
	select {
	case r := <-resultCh:
		t.Fatalf("the drain pair already finished (streams=%d persist=%d) while the scheduled persistence goroutine was still blocked in its own store call: persistence must be drained only after streams have been, so it can see work a still-finishing stream schedules", r.streams, r.persist)
	default:
	}

	close(st.blobRelease)

	r := <-resultCh
	if r.streams != 0 {
		t.Fatalf("abandoned streams = %d, want 0: the stream itself finished well inside the drain deadline", r.streams)
	}
	if r.persist != 0 {
		t.Fatalf("abandoned persist goroutines = %d, want 0: DrainPersistence must wait for a goroutine schedulePersist already launched, not merely notice it existed after the fact", r.persist)
	}

	<-reqDone
}
