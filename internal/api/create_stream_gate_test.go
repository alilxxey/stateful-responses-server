package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

// TestCreateResponseNonStreamingCreateNeverConsumesAStreamSlot is the probe
// this whole file exists for: with the gate set to exactly one slot and one
// NON-streaming create genuinely mid-upstream-call, a real streaming request
// through the real handler must be admitted, not rejected. Before the gate
// moved off router.go's own route-level middleware, this same shape produced
// a 429 naming a limit the caller was not hitting, a rejected_over_limit
// counted for a request that was never a stream, and an active_streams gauge
// reading 1 while zero streams were actually open - the gauge is documented
// as the HPA's own scaling signal, so that reading was not merely wrong, it
// was load-bearing.
//
// The non-streaming call's own upstream round trip is held open by a channel,
// not a sleep: this test knows the call is genuinely mid-flight because the
// fake upstream handler itself says so, not because it waited long enough
// and hoped.
//
// The streaming probe itself now runs against a real, quick-answering
// streaming model (fakeupstream.ModelText) rather than the 501 stub this
// test predates: the two calls share one upstream client, so the slow
// handler below only holds a request open for the model this test names
// explicitly ("slow-model"), and delegates every other model - including
// the streaming probe's own - to a real fakeupstream.Server underneath.
func TestCreateResponseNonStreamingCreateNeverConsumesAStreamSlot(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })

	fake := fakeupstream.Default()
	mux := http.NewServeMux()
	mux.HandleFunc("/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var env struct {
			Model string `json:"model"`
		}
		_ = json.Unmarshal(body, &env)
		if env.Model == "slow-model" {
			close(started)
			<-release
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"id":"x","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		fake.ServeHTTP(w, r)
	})
	hs := httptest.NewServer(mux)
	t.Cleanup(hs.Close)

	authenticator, err := auth.NewStatic(map[string]string{goodBearer: "owner-1"})
	if err != nil {
		t.Fatalf("auth.NewStatic: %v", err)
	}
	upClient, err := upstream.New(upstream.Options{BaseURL: hs.URL, MaxRetries: 0, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("upstream.New: %v", err)
	}
	gate := NewStreamGate(1)
	s := New(Deps{
		Auth: authenticator, Upstream: upClient, Store: storeHandleFor(testpg.PanicStore{}),
		Streams: gate, MaxRequestBytes: testMaxRequestBytes,
	})

	hsRouter := httptest.NewServer(s.Handler())
	t.Cleanup(hsRouter.Close)
	// Registered LAST, after both servers, so it runs FIRST (t.Cleanup is
	// LIFO): releaseOnce guarantees the slow handler above is unblocked
	// exactly once, even if an assertion between <-started and the ordinary
	// releaseOnce() call below fails t.Fatalf first. Without this, an early
	// failure leaves that handler parked on <-release forever, and either
	// Close above would hang the whole test binary waiting for a request
	// that will never finish - turning one assertion failure into an
	// unrelated timeout with nothing in the output to explain why.
	t.Cleanup(releaseOnce)

	// nonStreamingResult carries only data, never a call into t: a background
	// goroutine that called t.Fatal/t.Error after the main test goroutine has
	// already returned (exactly what an early-exit path below risks, since
	// this goroutine only unblocks once releaseOnce runs in cleanup) is
	// invalid use of *testing.T and can panic the whole run instead of
	// merely failing this one test. Every check on the outcome happens in
	// the main goroutine instead, and only on the path that actually reads
	// this channel.
	type nonStreamingResult struct {
		res *http.Response
		err error
	}
	nonStreamingDone := make(chan nonStreamingResult, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPost, hsRouter.URL+"/v1/responses", strings.NewReader(`{"model":"slow-model","store":false,"input":"hi"}`))
		if err != nil {
			nonStreamingDone <- nonStreamingResult{err: err}
			return
		}
		req.Header.Set("Authorization", "Bearer "+goodBearer)
		res, err := http.DefaultClient.Do(req)
		nonStreamingDone <- nonStreamingResult{res: res, err: err}
	}()

	<-started // the non-streaming create is now genuinely mid-upstream-call

	if activeGauge := obstest.GaugeValue(t, "active_streams", nil); activeGauge != 0 {
		t.Fatalf("active_streams gauge = %v while only a NON-streaming create is in flight, want 0: this is the documented autoscaling signal", activeGauge)
	}
	if gate.Active() != 0 {
		t.Fatalf("StreamGate.Active() = %d while only a non-streaming create is in flight, want 0", gate.Active())
	}

	rejectedBefore := obstest.CounterValue(t, "stream_terminations_total", map[string]string{"reason": obs.TerminationRejectedOverLimit})

	streamBodyReq := fmt.Sprintf(`{"model":%q,"store":false,"stream":true,"input":"hi"}`, fakeupstream.ModelText)
	streamReq, err := http.NewRequest(http.MethodPost, hsRouter.URL+"/v1/responses", strings.NewReader(streamBodyReq))
	if err != nil {
		t.Fatalf("build streaming request: %v", err)
	}
	streamReq.Header.Set("Authorization", "Bearer "+goodBearer)
	streamRes, err := http.DefaultClient.Do(streamReq)
	if err != nil {
		t.Fatalf("streaming request: %v", err)
	}
	streamBody, _ := io.ReadAll(streamRes.Body)
	streamRes.Body.Close()

	if streamRes.StatusCode == http.StatusTooManyRequests {
		t.Fatalf("streaming request rejected with 429 while only a non-streaming create was in flight (body=%s)", streamBody)
	}
	if streamRes.StatusCode != http.StatusOK {
		t.Fatalf("streaming request status = %d, want %d (the gate must have admitted it, and the stream itself must complete normally) (body=%s)",
			streamRes.StatusCode, http.StatusOK, streamBody)
	}
	if !bytes.Contains(streamBody, []byte("response.completed")) {
		t.Fatalf("streaming response body never carried a response.completed event: %s", streamBody)
	}

	rejectedAfter := obstest.CounterValue(t, "stream_terminations_total", map[string]string{"reason": obs.TerminationRejectedOverLimit})
	if rejectedAfter != rejectedBefore {
		t.Fatalf("stream_terminations_total{reason=rejected_over_limit} moved by %v while a genuine streaming request was correctly admitted", rejectedAfter-rejectedBefore)
	}

	releaseOnce()
	final := <-nonStreamingDone
	if final.err != nil {
		t.Fatalf("non-streaming request: %v", final.err)
	}
	defer final.res.Body.Close()
	if final.res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(final.res.Body)
		t.Fatalf("non-streaming create status = %d, want 200 (body=%s)", final.res.StatusCode, body)
	}
}

// TestCreateResponseStreamingRequestRejectedWhenGateFull is the positive
// control for the probe above: with the one slot genuinely held by
// something the gate is right to call a stream, a stream:true request
// through the real handler gets the true 429 - the same message, the same
// rate_limit_exceeded code, and the same counter movement a client and an
// operator are each supposed to be able to trust.
func TestCreateResponseStreamingRequestRejectedWhenGateFull(t *testing.T) {
	gate := NewStreamGate(1)
	if !gate.TryAcquire() {
		t.Fatal("TryAcquire on a fresh one-slot gate failed")
	}
	defer gate.Release()

	authenticator, err := auth.NewStatic(map[string]string{goodBearer: "owner-1"})
	if err != nil {
		t.Fatalf("auth.NewStatic: %v", err)
	}
	s := New(Deps{
		Auth: authenticator, Store: storeHandleFor(testpg.PanicStore{}),
		Streams: gate, MaxRequestBytes: testMaxRequestBytes,
	})

	before := obstest.CounterValue(t, "stream_terminations_total", map[string]string{"reason": obs.TerminationRejectedOverLimit})

	rec := serveCreateResponse(s, `{"model":"m","stream":true}`)
	assertErrorEnvelope(t, rec, http.StatusTooManyRequests, ErrorTypeRateLimit, CodeRateLimitExceeded,
		"Too many concurrent streams on this server. Retry shortly.", "")

	after := obstest.CounterValue(t, "stream_terminations_total", map[string]string{"reason": obs.TerminationRejectedOverLimit})
	if after != before+1 {
		t.Fatalf("stream_terminations_total{reason=rejected_over_limit} = %v, want %v", after, before+1)
	}
}
