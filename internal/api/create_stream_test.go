package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

// newCreateStreamTestServer mirrors newCreateSyncTestServer (create_sync_test.go),
// with one addition: a caller-supplied *StreamGate, since several tests here
// need to observe Active() moving around the request itself rather than only
// its final value. A nil gate gets an unbounded one, matching New's own
// default.
func newCreateStreamTestServer(t *testing.T, upURL string, st store.Store, gate *StreamGate) *Server {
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
	if gate == nil {
		gate = NewStreamGate(0)
	}
	return New(Deps{
		Auth: authenticator, Upstream: upClient, Store: storeHandleFor(st), Streams: gate,
		MaxRequestBytes: testMaxRequestBytes, MaxChainDepth: 50, MaxHistoryItems: 1000, PrefixWalkDepth: 50,
	})
}

// sseFrame is one parsed frame off the wire: the event: line, the
// sequence_number and type keys the emitter splices in, and the raw
// remainder for a caller to decode into whichever typed payload the event's
// own type names. This lives here, in the untagged suite, rather than in
// the integration-tagged harness that also depends on it
// (harness_integration_test.go's own assertStreamContract): a build tag
// hides its file from a run that does not request it, and every test in
// this package - tagged or not - has to see the same parseSSE and the same
// sseFrame shape, so the one definition has to live somewhere neither tag
// hides.
type sseFrame struct {
	EventLine string
	Type      string
	Seq       int64
	Fields    map[string]json.RawMessage
}

// parseSSE splits body into its frames and decodes each one's wire shape
// exactly, failing the test loudly on anything that does not match: a
// missing event: line, a data: line that is not JSON, or a type field that
// disagrees with the event: line right next to it (deployed clients read
// either one, per Emitter's own doc comment, so the two must never differ).
// The trailing "data: [DONE]" sentinel is reported as its own final element
// with Type "[DONE]" and no Fields, rather than silently dropped, so a
// caller can assert it is really the last frame and that it is not
// duplicated by a synthesised terminator that had nothing to add.
func parseSSE(t testing.TB, body string) []sseFrame {
	t.Helper()
	raw := strings.TrimRight(body, "\n")
	if raw == "" {
		return nil
	}
	blocks := strings.Split(raw, "\n\n")
	frames := make([]sseFrame, 0, len(blocks))
	for _, b := range blocks {
		b = strings.TrimSpace(b)
		if b == "" {
			continue
		}
		lines := strings.Split(b, "\n")
		var eventLine, dataLine string
		var sawEvent, sawData bool
		for _, l := range lines {
			switch {
			case strings.HasPrefix(l, "event: "):
				eventLine = strings.TrimPrefix(l, "event: ")
				sawEvent = true
			case strings.HasPrefix(l, "data: "):
				dataLine = strings.TrimPrefix(l, "data: ")
				sawData = true
			}
		}
		if !sawData {
			t.Fatalf("sse frame carries no data: line: %q", b)
		}
		if dataLine == "[DONE]" {
			if sawEvent {
				t.Fatalf("the [DONE] sentinel must carry no event: line of its own, got %q", eventLine)
			}
			frames = append(frames, sseFrame{Type: "[DONE]"})
			continue
		}
		if !sawEvent {
			t.Fatalf("sse frame carries no event: line: %q", b)
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal([]byte(dataLine), &fields); err != nil {
			t.Fatalf("sse data: line is not a JSON object: %v (line=%s)", err, dataLine)
		}
		var typ string
		if err := json.Unmarshal(fields["type"], &typ); err != nil {
			t.Fatalf("sse payload carries no valid \"type\" key: %v (line=%s)", err, dataLine)
		}
		if typ != eventLine {
			t.Fatalf("event: line %q disagrees with payload type %q: deployed clients read either one", eventLine, typ)
		}
		var seq int64
		if err := json.Unmarshal(fields["sequence_number"], &seq); err != nil {
			t.Fatalf("sse payload carries no valid \"sequence_number\" key: %v (line=%s)", err, dataLine)
		}
		frames = append(frames, sseFrame{EventLine: eventLine, Type: typ, Seq: seq, Fields: fields})
	}
	return frames
}

// eventTypes renders frames' own Type sequence, for a single-line diff
// against the exact ordering a test expects.
func eventTypes(frames []sseFrame) []string {
	out := make([]string, len(frames))
	for i, f := range frames {
		out[i] = f.Type
	}
	return out
}

// decodeField unmarshals one named field of f's own payload into v, failing
// the test loudly if the key is missing or does not decode - never silently
// leaving v at its zero value, which would make a wrong wire shape
// indistinguishable from a correct one that merely happened to carry a zero.
func decodeField(t *testing.T, f sseFrame, key string, v any) {
	t.Helper()
	raw, ok := f.Fields[key]
	if !ok {
		t.Fatalf("event %q carries no %q field", f.Type, key)
	}
	if err := json.Unmarshal(raw, v); err != nil {
		t.Fatalf("event %q field %q: %v (raw=%s)", f.Type, key, err, raw)
	}
}

// decodeResponse decodes f's own "response" field into the real
// translate.Response type, the shape response.created, response.in_progress
// and every terminator carries.
func decodeResponse(t *testing.T, f sseFrame) translate.Response {
	t.Helper()
	var resp translate.Response
	decodeField(t, f, "response", &resp)
	return resp
}

// requireSequenceNumbersAreExactlyOneToN pins the durable-cursor guarantee
// literally: not merely "increasing", which a sequence with gaps would also
// satisfy, but the exact values 1..len(frames) in order, matching what a
// single shared counter incremented once per successful emit actually
// produces.
func requireSequenceNumbersAreExactlyOneToN(t *testing.T, frames []sseFrame) {
	t.Helper()
	for i, f := range frames {
		if f.Type == "[DONE]" {
			continue
		}
		want := int64(i + 1)
		if f.Seq != want {
			t.Fatalf("event[%d] (%s) sequence_number = %d, want %d: sequence numbers must be exactly 1..N with no gaps or repeats",
				i, f.Type, f.Seq, want)
		}
	}
}

// --- clean stream ---

// TestCreateStreamingCleanStreamWireBytesAndPersistence drives the real
// handler over real HTTP against fakeupstream's own textScenario and checks
// both halves of the contract by value: the exact wire bytes a client reads
// (event ordering, sequence numbers, and the delta/terminal payload content)
// and what a stored turn ends up holding once the detached finishTurn
// goroutine lands.
func TestCreateStreamingCleanStreamWireBytesAndPersistence(t *testing.T) {
	fake, upURL := startFakeUpstream(t)
	st := newSyncStore()
	gate := NewStreamGate(4)
	s := newCreateStreamTestServer(t, upURL, st, gate)

	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	chunkCPUBefore := obstest.HistogramCount(t, "chunk_cpu_seconds", nil)
	phaseEmitBefore := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhaseEmit, "streaming": "true"})

	body := fmt.Sprintf(`{"model":%q,"store":true,"stream":true,"input":[{"role":"user","content":"hi"}]}`, fakeupstream.ModelText)
	httpReq, err := http.NewRequest(http.MethodPost, hs.URL+"/v1/responses", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+goodBearer)
	res, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("http request: %v", err)
	}
	defer res.Body.Close()

	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(res.Body)
		t.Fatalf("status = %d, want 200 (body=%s)", res.StatusCode, body)
	}
	if ct := res.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}

	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	events := parseSSE(t, string(raw))

	wantTypes := []string{
		translate.EventResponseCreated,
		translate.EventResponseInProgress,
		translate.EventOutputItemAdded,
		translate.EventContentPartAdded,
		translate.EventOutputTextDelta,
		translate.EventOutputTextDone,
		translate.EventContentPartDone,
		translate.EventOutputItemDone,
		translate.EventResponseCompleted,
		"[DONE]",
	}
	if got := eventTypes(events); !stringSlicesEqual(got, wantTypes) {
		t.Fatalf("event type sequence = %v, want %v (full body=%s)", got, wantTypes, raw)
	}
	requireSequenceNumbersAreExactlyOneToN(t, events)

	created := decodeResponse(t, events[0])
	if created.Status != translate.StatusInProgress {
		t.Fatalf("response.created status = %q, want %q", created.Status, translate.StatusInProgress)
	}
	if len(created.Output) != 0 {
		t.Fatalf("response.created output = %+v, want empty: nothing has streamed yet", created.Output)
	}
	if created.Usage != nil {
		t.Fatalf("response.created usage = %+v, want nil: not knowable before the turn finishes", created.Usage)
	}

	var deltaPayload translate.OutputTextDeltaPayload
	decodeField(t, events[4], "delta", &deltaPayload.Delta)
	if deltaPayload.Delta != "Hello" {
		t.Fatalf("output_text.delta delta = %q, want %q", deltaPayload.Delta, "Hello")
	}

	completed := decodeResponse(t, events[8])
	if completed.Status != translate.StatusCompleted {
		t.Fatalf("response.completed status = %q, want %q", completed.Status, translate.StatusCompleted)
	}
	if completed.Error != nil {
		t.Fatalf("response.completed error = %+v, want nil", completed.Error)
	}
	if len(completed.Output) != 1 || completed.Output[0].Message == nil {
		t.Fatalf("response.completed output = %+v, want exactly one message item", completed.Output)
	}
	msg := completed.Output[0].Message
	if len(msg.Content) != 1 || msg.Content[0].Text != "Hello" {
		t.Fatalf("response.completed output[0] content = %+v, want one part carrying %q", msg.Content, "Hello")
	}
	if msg.Status != translate.ItemStatusCompleted {
		t.Fatalf("response.completed output[0] status = %q, want %q", msg.Status, translate.ItemStatusCompleted)
	}
	if completed.Usage == nil || completed.Usage.InputTokens != 12 || completed.Usage.OutputTokens != 4 || completed.Usage.TotalTokens != 16 {
		t.Fatalf("response.completed usage = %+v, want input=12 output=4 total=16 (fakeupstream's own textScenario usage)", completed.Usage)
	}

	upReq, ok := fake.LastRequest()
	if !ok {
		t.Fatal("fake upstream received no request at all")
	}
	if !upReq.Stream {
		t.Fatal("upstream request Stream = false, want true")
	}
	if upReq.Auth != "Bearer "+goodBearer {
		t.Fatalf("upstream Authorization = %q, want passthrough of the caller's own bearer", upReq.Auth)
	}

	st.waitForFinishTurn(t)
	gotStatus := st.lastStatus()
	if gotStatus.Status != store.StatusCompleted {
		t.Fatalf("stored Status = %q, want %q", gotStatus.Status, store.StatusCompleted)
	}
	if len(gotStatus.Error) != 0 {
		t.Fatalf("stored Error = %s, want empty on a completed turn", gotStatus.Error)
	}
	created2 := st.createdResponses()
	if len(created2) != 1 || created2[0].ID != completed.ID {
		t.Fatalf("CreateResponse rows = %+v, want exactly one row for the id the client received (%q)", created2, completed.ID)
	}

	blob := st.lastBlob()
	blobRaw, err := store.DecompressBlob(nil, blob.Body)
	if err != nil {
		t.Fatalf("decompress stored prefix blob: %v", err)
	}
	messages, err := translate.UnmarshalMessages(blobRaw)
	if err != nil {
		t.Fatalf("unmarshal stored prefix messages: %v (raw=%s)", err, blobRaw)
	}
	var foundAssistantAnswer bool
	for _, m := range messages {
		if m.Role != translate.ChatRoleAssistant {
			continue
		}
		var text string
		if json.Unmarshal(m.Content, &text) == nil && text == "Hello" {
			foundAssistantAnswer = true
		}
	}
	if !foundAssistantAnswer {
		t.Fatalf("stored prefix messages = %s, want an assistant message carrying %q", blobRaw, "Hello")
	}

	// The materialised prefix blob above is derived from acc.Items(), not a
	// promise that the item ROWS finishTurn writes alongside it carry the
	// same content; both are asserted independently so a caller that drops
	// output from the item-row write while still deriving the blob
	// correctly (or vice versa) cannot pass silently. AppendItems is called
	// twice for this turn - once for the input persistInput wrote, once for
	// the output finishTurn wrote - so this filters to the output half by
	// Origin rather than assuming appendedItems() holds only one batch.
	var items []store.Item
	for _, it := range st.appendedItems() {
		if it.Origin == store.OriginOutput {
			items = append(items, it)
		}
	}
	if len(items) != 1 {
		t.Fatalf("appended output items = %+v, want exactly one row", items)
	}
	storedItem, err := translate.FromStored(items[0].Type, items[0].Payload)
	if err != nil {
		t.Fatalf("decode stored item: %v (type=%s payload=%s)", err, items[0].Type, items[0].Payload)
	}
	if storedItem.Message == nil || len(storedItem.Message.Content) != 1 || storedItem.Message.Content[0].Text != "Hello" {
		t.Fatalf("stored item = %+v, want a message item carrying %q", storedItem, "Hello")
	}

	// textScenario scripts four chunks (role, content, finish, usage), each
	// its own stream.Next()/acc.Ingest call, so OnChunkCPU - wired once per
	// Ingest call, never once per stream - must fire exactly four times.
	if got := obstest.HistogramCount(t, "chunk_cpu_seconds", nil); got != chunkCPUBefore+4 {
		t.Fatalf("chunk_cpu_seconds count = %d, want %d: createStreaming must wire AccumulatorOptions.OnChunkCPU", got, chunkCPUBefore+4)
	}
	if got := obstest.HistogramCount(t, "overhead_seconds", map[string]string{"phase": obs.PhaseEmit, "streaming": "true"}); got != phaseEmitBefore+1 {
		t.Fatalf("overhead_seconds{phase=emit,streaming=true} count = %d, want %d: createStreaming must time obs.PhaseEmit around the emit loop", got, phaseEmitBefore+1)
	}

	if gate.Active() != 0 {
		t.Fatalf("StreamGate.Active() = %d after the stream ended, want 0: the slot must be released once the stream is over", gate.Active())
	}
	if got := obstest.GaugeValue(t, "active_streams", nil); got != 0 {
		t.Fatalf("active_streams gauge = %v after the stream ended, want 0", got)
	}
}

// TestCreateStreamingEchoesUpstreamResolvedModelNotRequested is the
// streaming sibling of TestCreateSyncEchoesUpstreamResolvedModelNotRequested:
// the request names an alias, the scripted upstream's first chunk answers
// with a different, concrete model in its own "model" field (a real chunk
// need not repeat it on every frame - only the first one here carries it,
// pinning that the accumulator keeps the last value it actually saw rather
// than requiring every chunk to agree). response.created, emitted before
// any chunk has arrived, still carries the request's own alias - nothing
// has been resolved yet at that point - but the terminal
// response.completed snapshot, and the row this turn persists, must both
// carry the resolved name.
func TestCreateStreamingEchoesUpstreamResolvedModelNotRequested(t *testing.T) {
	const requested = "team-alias-stream"
	const resolved = "concrete-model-v9"
	chunk1 := fmt.Sprintf(`{"id":"x","object":"chat.completion.chunk","created":1,"model":%q,`+
		`"choices":[{"index":0,"delta":{"role":"assistant","content":"Hello"},"finish_reason":null}]}`, resolved)
	chunk2 := `{"id":"x","object":"chat.completion.chunk","created":1,"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`

	fake := fakeupstream.New()
	fake.Register(requested, fakeupstream.Scenario{Steps: []fakeupstream.Step{{
		Status: http.StatusOK,
		Chunks: []string{chunk1, chunk2},
	}}})
	hs := httptest.NewServer(fake)
	t.Cleanup(hs.Close)
	t.Cleanup(fake.Close)

	st := newSyncStore()
	s := newCreateStreamTestServer(t, hs.URL, st, nil)
	router := httptest.NewServer(s.Handler())
	t.Cleanup(router.Close)

	body := fmt.Sprintf(`{"model":%q,"store":true,"stream":true,"input":[{"role":"user","content":"hi"}]}`, requested)
	httpReq, err := http.NewRequest(http.MethodPost, router.URL+"/v1/responses", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+goodBearer)
	res, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("http request: %v", err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", res.StatusCode, raw)
	}
	events := parseSSE(t, string(raw))

	created := decodeResponse(t, events[0])
	if created.Model != requested {
		t.Fatalf("response.created Model = %q, want the requested alias %q: nothing has been resolved before the first upstream frame arrives", created.Model, requested)
	}

	var completed translate.Response
	var sawCompleted bool
	for _, ev := range events {
		if ev.Type == translate.EventResponseCompleted {
			completed = decodeResponse(t, ev)
			sawCompleted = true
		}
	}
	if !sawCompleted {
		t.Fatalf("no response.completed event in the stream: %s", raw)
	}
	if completed.Model != resolved {
		t.Fatalf("response.completed Model = %q, want the upstream-resolved %q, not the requested alias %q", completed.Model, resolved, requested)
	}

	st.waitForFinishTurn(t)
	createdRows := st.createdResponses()
	if len(createdRows) != 1 || createdRows[0].Model != requested {
		t.Fatalf("CreateResponse's own Model = %+v, want the requested alias %q: nothing is resolved before the upstream call runs", createdRows, requested)
	}
	gotStatus := st.lastStatus()
	if gotStatus.Model == nil || *gotStatus.Model != resolved {
		t.Fatalf("stored StatusUpdate.Model = %v, want a pointer to the resolved %q", gotStatus.Model, resolved)
	}
}

// stringSlicesEqual is a plain value comparison, kept local rather than
// pulled from a third-party slices helper this module does not otherwise
// depend on.
func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// --- truncated upstream, client still connected ---

// TestCreateStreamingTruncatedUpstreamReportsFailedNotCompleted is the
// hazard this whole milestone names explicitly: a client that stays
// connected while the UPSTREAM connection breaks mid-reply must never read
// a clean finish. fakeupstream.ModelTruncate sends two real content chunks
// and then closes the connection without ever writing the "[DONE]"
// sentinel - the same wire shape a pod killed mid-generation leaves behind.
func TestCreateStreamingTruncatedUpstreamReportsFailedNotCompleted(t *testing.T) {
	_, upURL := startFakeUpstream(t)
	st := newSyncStore()
	s := newCreateStreamTestServer(t, upURL, st, nil)

	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	body := fmt.Sprintf(`{"model":%q,"store":true,"stream":true,"input":[{"role":"user","content":"go on"}]}`, fakeupstream.ModelTruncate)
	httpReq, err := http.NewRequest(http.MethodPost, hs.URL+"/v1/responses", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+goodBearer)
	res, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("http request: %v", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(res.Body)
		t.Fatalf("status = %d, want 200 (body=%s)", res.StatusCode, body)
	}
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	events := parseSSE(t, string(raw))

	// The exact type sequence fakeupstream.ModelTruncate's own two chunks
	// (a role-only opener, contributing nothing, then one content delta)
	// produce: open a message, one delta, then acc.Close's own close-out
	// (no finish_reason chunk ever arrived, so the item closes completed,
	// per Accumulator.Close's own documented default), then the
	// terminator - response.failed, never response.completed - and the
	// sentinel.
	wantTypes := []string{
		translate.EventResponseCreated,
		translate.EventResponseInProgress,
		translate.EventOutputItemAdded,
		translate.EventContentPartAdded,
		translate.EventOutputTextDelta,
		translate.EventOutputTextDone,
		translate.EventContentPartDone,
		translate.EventOutputItemDone,
		translate.EventResponseFailed,
		"[DONE]",
	}
	if got := eventTypes(events); !stringSlicesEqual(got, wantTypes) {
		t.Fatalf("event type sequence = %v, want %v (full body=%s)", got, wantTypes, raw)
	}
	requireSequenceNumbersAreExactlyOneToN(t, events)

	const wantPartialText = "Connection drops before this reply finishes"

	var deltaPayload translate.OutputTextDeltaPayload
	decodeField(t, events[4], "delta", &deltaPayload.Delta)
	if deltaPayload.Delta != wantPartialText {
		t.Fatalf("output_text.delta delta = %q, want %q", deltaPayload.Delta, wantPartialText)
	}

	terminator := events[len(events)-2]
	resp := decodeResponse(t, terminator)
	if resp.Status != translate.StatusFailed {
		t.Fatalf("terminal response.status = %q, want %q", resp.Status, translate.StatusFailed)
	}
	if resp.Error == nil || resp.Error.Code != translate.CodeServerError {
		t.Fatalf("terminal response.error = %+v, want a server_error object", resp.Error)
	}
	// What the client actually received on the wire (the delta above) must
	// equal what the terminal snapshot's own output claims, and both must
	// equal what actually reaches the store: three independent readings of
	// the same partial sentence that must all agree, not merely each be
	// individually non-empty.
	if len(resp.Output) != 1 || resp.Output[0].Message == nil || len(resp.Output[0].Message.Content) == 0 {
		t.Fatalf("terminal response.output = %+v, want the one partially-streamed message item", resp.Output)
	}
	if text := resp.Output[0].Message.Content[0].Text; text != wantPartialText {
		t.Fatalf("terminal response.output[0] text = %q, want %q (the exact wire delta above)", text, wantPartialText)
	}

	st.waitForFinishTurn(t)
	gotStatus := st.lastStatus()
	if gotStatus.Status != store.StatusFailed {
		t.Fatalf("stored Status = %q, want %q: a truncated upstream must not leave the turn recorded as completed", gotStatus.Status, store.StatusFailed)
	}
	if len(gotStatus.Error) == 0 {
		t.Fatal("stored Error is empty, want the classified failure object")
	}

	var foundStoredItem bool
	for _, it := range st.appendedItems() {
		if it.Origin != store.OriginOutput {
			continue
		}
		storedItem, err := translate.FromStored(it.Type, it.Payload)
		if err != nil {
			t.Fatalf("decode stored output item: %v (type=%s payload=%s)", err, it.Type, it.Payload)
		}
		if storedItem.Message != nil && len(storedItem.Message.Content) > 0 && storedItem.Message.Content[0].Text == wantPartialText {
			foundStoredItem = true
		}
	}
	if !foundStoredItem {
		t.Fatalf("no appended output item carries exactly %q: the stored item must equal both the wire delta and the terminal snapshot", wantPartialText)
	}
}

// --- client disconnect mid-generation ---

// failAfterWriter is a minimal http.ResponseWriter that lets the first
// allow writes through to an in-memory buffer and fails every write after
// that, deterministically: no real network socket, no race against how
// quickly an OS notices a closed connection, just a fixed count. It
// implements neither http.Flusher nor a write-deadline setter on purpose -
// Emitter's own flush and write-deadline calls both already tolerate
// http.ErrNotSupported (see sse.go's write and flush), which is exactly
// what http.NewResponseController reports for a writer that does not
// implement either.
type failAfterWriter struct {
	header http.Header
	buf    bytes.Buffer
	allow  int
	writes int
}

func newFailAfterWriter(allow int) *failAfterWriter {
	return &failAfterWriter{header: make(http.Header), allow: allow}
}

func (w *failAfterWriter) Header() http.Header { return w.header }

func (w *failAfterWriter) WriteHeader(int) {}

var errSimulatedDisconnect = errors.New("simulated client disconnect")

func (w *failAfterWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes > w.allow {
		return 0, errSimulatedDisconnect
	}
	return w.buf.Write(p)
}

// TestCreateStreamingClientDisconnectMidGenerationStopsCleanly is the
// disconnect hazard: a client that goes away mid-stream must not read a
// success, must not leave its turn recorded as completed, and must not
// leave the upstream call - or the goroutine reading it - behind. The
// client-side write failure is deterministic (failAfterWriter, not a real
// socket) and the upstream side proves its own connection was actually torn
// down by closing upstreamCanceled the moment its own request context ends,
// which only happens once this server's own stream.Close cancels the
// context it derived from the incoming request.
func TestCreateStreamingClientDisconnectMidGenerationStopsCleanly(t *testing.T) {
	upstreamCanceled := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		rc := http.NewResponseController(w)
		io.WriteString(w, fakeupstream.TextChunk("hello "))
		rc.Flush()
		io.WriteString(w, fakeupstream.TextChunk("world"))
		rc.Flush()
		<-r.Context().Done()
		close(upstreamCanceled)
	})
	hs := httptest.NewServer(mux)
	t.Cleanup(hs.Close)

	st := newSyncStore()
	gate := NewStreamGate(4)
	s := newCreateStreamTestServer(t, hs.URL, st, gate)

	disconnectBefore := obstest.CounterValue(t, "client_disconnect_midstream_total", nil)
	reasonBefore := obstest.CounterValue(t, "stream_terminations_total", map[string]string{"reason": obs.TerminationClientDisconnect})
	unterminatedBefore := obstest.CounterValue(t, "streams_unterminated_total", nil)

	body := `{"model":"disconnect-model","store":true,"stream":true,"input":[{"role":"user","content":"go on"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+goodBearer)

	// Allows exactly response.created and response.in_progress through, then
	// fails every write after that - guaranteed to land mid-generation,
	// since the upstream handler above always sends real content before it
	// ever blocks.
	fw := newFailAfterWriter(2)
	s.Handler().ServeHTTP(fw, req)

	select {
	case <-upstreamCanceled:
	case <-time.After(5 * time.Second):
		t.Fatal("the upstream request was never canceled: stream.Close did not propagate the disconnect, leaking the upstream connection and its own goroutine")
	}

	if fw.writes != 3 {
		t.Fatalf("writer saw %d Write calls, want exactly 3 (created, in_progress, then the one write that fails): "+
			"once a write has failed, the emitter must never attempt another, not even for its own synthesised terminator or the [DONE] sentinel", fw.writes)
	}
	if bytes.Contains(fw.buf.Bytes(), []byte(translate.EventResponseCompleted)) {
		t.Fatalf("a disconnected client's own buffer carries response.completed: %s", fw.buf.Bytes())
	}

	disconnectAfter := obstest.CounterValue(t, "client_disconnect_midstream_total", nil)
	if disconnectAfter != disconnectBefore+1 {
		t.Fatalf("client_disconnect_midstream_total = %v, want %v (exactly one increment for one disconnected stream)", disconnectAfter, disconnectBefore+1)
	}
	reasonAfter := obstest.CounterValue(t, "stream_terminations_total", map[string]string{"reason": obs.TerminationClientDisconnect})
	if reasonAfter != reasonBefore+1 {
		t.Fatalf("stream_terminations_total{reason=client_disconnect} = %v, want %v", reasonAfter, reasonBefore+1)
	}
	// A client disconnecting is the ordinary, most common way a stream
	// ends, already fully accounted for by the two counters just checked;
	// it must NOT also move streams_unterminated_total, which exists to
	// flag a defect in this server, not a caller hanging up.
	unterminatedAfter := obstest.CounterValue(t, "streams_unterminated_total", nil)
	if unterminatedAfter != unterminatedBefore {
		t.Fatalf("streams_unterminated_total moved by %v on a client disconnect, want 0: that counter must stay reserved for a handler bug", unterminatedAfter-unterminatedBefore)
	}

	if gate.Active() != 0 {
		t.Fatalf("StreamGate.Active() = %d after the disconnected stream ended, want 0: the slot must still be released", gate.Active())
	}

	drainCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if remaining := s.DrainPersistence(drainCtx); remaining != 0 {
		t.Fatalf("DrainPersistence abandoned %d goroutines, want 0: a disconnected client's own turn must still finish persisting, tracked like any other", remaining)
	}

	if st.statusCount() == 0 {
		t.Fatal("no terminal status was recorded even though DrainPersistence reported zero abandoned: the write was never actually tracked")
	}
	gotStatus := st.lastStatus()
	if gotStatus.Status != store.StatusFailed {
		t.Fatalf("stored Status = %q, want %q: a client that disconnected must not leave its turn recorded as completed", gotStatus.Status, store.StatusFailed)
	}
	var errObj translate.ResponseError
	if err := json.Unmarshal(gotStatus.Error, &errObj); err != nil {
		t.Fatalf("decode stored error: %v (raw=%s)", err, gotStatus.Error)
	}
	// The literal text, not disconnectError.Message: this assertion exists
	// to guard that literal, so taking its own expectation from the symbol
	// it guards would make it pass even if the message text changed to
	// something else disconnectError still happened to define.
	const wantDisconnectMessage = "the client disconnected before the response completed"
	if errObj.Message != wantDisconnectMessage {
		t.Fatalf("stored error.message = %q, want %q", errObj.Message, wantDisconnectMessage)
	}

	// The item row IS kept, for an operator's own forensics - finishTurn's
	// own content-write step is unconditional, gated only on contentWritten,
	// never on historyReplayable. Exactly "hello " (with its trailing
	// space), not merely containing "hello": the mux above sends "hello "
	// as its own complete chunk and "world" as a second chunk this loop
	// never reaches at all, since the write failure lands on the very
	// first chunk's own first emitted event and breaks the loop before
	// stream.Next() is ever called a second time.
	const wantPartialText = "hello "
	var foundPartialItem bool
	for _, it := range st.appendedItems() {
		if it.Origin != store.OriginOutput {
			continue
		}
		storedItem, err := translate.FromStored(it.Type, it.Payload)
		if err != nil {
			t.Fatalf("decode stored output item: %v (type=%s payload=%s)", err, it.Type, it.Payload)
		}
		if storedItem.Message != nil && len(storedItem.Message.Content) > 0 && storedItem.Message.Content[0].Text == wantPartialText {
			foundPartialItem = true
		}
	}
	if !foundPartialItem {
		t.Fatalf("no output item row carries exactly %q: it must still be kept for an operator's own forensics even though replay must ignore it", wantPartialText)
	}

	// The one guarantee this whole scenario exists to prove: NO prefix
	// blob exists for this turn at all. A blob is what the NEXT turn's own
	// render reads without ever touching an item row again; writing one
	// here would make the content the client never received the starting
	// point for every turn built on this one, permanently, since each
	// later blob is derived from the one before it.
	if len(st.blobs) != 0 {
		t.Fatalf("a prefix blob was written for a disconnected turn (%d blob(s), kind=%v): "+
			"a disconnected turn must never contribute a prefix a follow-up turn could inherit",
			len(st.blobs), st.blobs[0].Kind)
	}
}

// TestCreateStreamingSetWriteDeadlineFailureIsRecordedAsFailedNotCompleted
// is C9/I21's own reproduction, driven through the real production call
// chain end to end: a real chi router, a real Accumulator, a real upstream
// producing a genuinely complete reply (fakeupstream.Default's own
// ModelText scenario, which always reaches a real finish_reason:"stop"),
// against a ResponseWriter whose SetWriteDeadline starts failing mid-stream
// with the exact non-http.ErrNotSupported shape a force-closed connection
// under a still-running handler produces. Before sse.go's own write latched
// this into writeErr, createStreaming's emit classified it as "anything
// else Emit can fail with" rather than a disconnect: disconnected stayed
// false, stream.Err() and ingestErr both stayed nil (the loop was cut by
// this function's own break, not by the upstream or the accumulator), and
// StatusFromFinishReason("") read the never-reached empty finish reason as
// a clean stop - a truncated reply durably stamped completed, poisoning
// every later previous_response_id and prefix-chain read built on it. This
// is a client-write failure, not an upstream one - the fake upstream is
// never interrupted at all - the distinct path from the already-covered
// truncated-upstream sibling above, which fails on the opposite side of
// the connection.
func TestCreateStreamingSetWriteDeadlineFailureIsRecordedAsFailedNotCompleted(t *testing.T) {
	_, upURL := startFakeUpstream(t)
	st := newSyncStore()
	s := newCreateStreamTestServer(t, upURL, st, nil)

	disconnectBefore := obstest.CounterValue(t, "client_disconnect_midstream_total", nil)
	unterminatedBefore := obstest.CounterValue(t, "streams_unterminated_total", nil)

	body := fmt.Sprintf(`{"model":%q,"store":true,"stream":true,"input":[{"role":"user","content":"go on"}]}`, fakeupstream.ModelText)
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+goodBearer)

	// Allows exactly response.created and response.in_progress through,
	// then fails every write after that with the real force-closed-
	// connection error shape: guaranteed to land on the very first event
	// the readLoop itself emits, well before fakeupstream.Default's own
	// finish_reason:"stop" chunk (its third of four) is ever ingested.
	dw := newDeadlineFailingWriter(2)
	s.Handler().ServeHTTP(dw, req)

	if bytes.Contains(dw.buf.Bytes(), []byte(translate.EventResponseCompleted)) {
		t.Fatalf("a client cut off mid-generation still received response.completed on the wire: %s", dw.buf.Bytes())
	}

	drainCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if remaining := s.DrainPersistence(drainCtx); remaining != 0 {
		t.Fatalf("DrainPersistence abandoned %d goroutines, want 0", remaining)
	}

	if st.statusCount() == 0 {
		t.Fatal("no terminal status was recorded even though DrainPersistence reported zero abandoned")
	}
	gotStatus := st.lastStatus()
	if gotStatus.Status != store.StatusFailed {
		t.Fatalf("stored Status = %q, want %q: a stream cut short by a non-write emit failure must never be persisted as completed", gotStatus.Status, store.StatusFailed)
	}

	disconnectAfter := obstest.CounterValue(t, "client_disconnect_midstream_total", nil)
	if disconnectAfter != disconnectBefore+1 {
		t.Fatalf("client_disconnect_midstream_total = %v, want %v: a SetWriteDeadline failure is an ordinary disconnect, not a server defect", disconnectAfter, disconnectBefore+1)
	}
	// The counter documented as counting only a genuine handler bug, never
	// the network under it, must stay untouched by this failure - the
	// second, independent consequence I21 names alongside the completed-
	// lie above.
	unterminatedAfter := obstest.CounterValue(t, "streams_unterminated_total", nil)
	if unterminatedAfter != unterminatedBefore {
		t.Fatalf("streams_unterminated_total moved by %v on a client disconnect, want 0", unterminatedAfter-unterminatedBefore)
	}
}

// --- slot released exactly once, when the stream ends ---

// TestCreateStreamingSlotHeldWhileOpenReleasedExactlyOnceWhenStreamEnds is
// the direct proof for the concurrency-gate guarantee: the slot is genuinely
// occupied while a real stream is genuinely open (proven by reading live
// bytes off it, not by waiting and hoping), then genuinely free again once
// the stream ends - not before, and (StreamGate.Release has no idempotency
// guard of its own; a defer registered exactly once is what this test is
// checking is exactly what create_stream.go does) not more than once.
func TestCreateStreamingSlotHeldWhileOpenReleasedExactlyOnceWhenStreamEnds(t *testing.T) {
	const model = "hold-model"
	chunk := `{"id":"x","object":"chat.completion.chunk","created":1,"model":"hold-model","choices":[{"index":0,"delta":{"content":"partial"},"finish_reason":null}]}`
	release := make(chan struct{})
	hold := 1

	fake := fakeupstream.New()
	fake.Register(model, fakeupstream.Scenario{Steps: []fakeupstream.Step{{
		Status: http.StatusOK,
		Chunks: []string{chunk},
		Timing: &fakeupstream.Timing{HoldAfter: &hold, Release: release},
	}}})
	hs := httptest.NewServer(fake)
	t.Cleanup(hs.Close)
	t.Cleanup(fake.Close)

	gate := NewStreamGate(1)
	s := newCreateStreamTestServer(t, hs.URL, testpg.PanicStore{}, gate)
	router := httptest.NewServer(s.Handler())
	t.Cleanup(router.Close)

	body := fmt.Sprintf(`{"model":%q,"store":false,"stream":true,"input":"hi"}`, model)
	httpReq, err := http.NewRequest(http.MethodPost, router.URL+"/v1/responses", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+goodBearer)

	res, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("http request: %v", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(res.Body)
		t.Fatalf("status = %d, want 200 (body=%s)", res.StatusCode, b)
	}

	// Reads exactly the five frames the one held chunk produces
	// (response.created, response.in_progress, output_item.added,
	// content_part.added, output_text.delta) before checking Active():
	// a real blocking read, not a sleep, so by the time it returns those
	// bytes are genuinely already on the wire and the stream is genuinely
	// still open (the upstream is parked in its own hold, waiting on
	// release).
	scanner := bufio.NewScanner(res.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	blank := 0
	for blank < 5 && scanner.Scan() {
		if scanner.Text() == "" {
			blank++
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("read live frames: %v", err)
	}
	if blank != 5 {
		t.Fatalf("only read %d of the 5 expected frames before the body ended", blank)
	}

	if got := gate.Active(); got != 1 {
		t.Fatalf("StreamGate.Active() = %d while the stream is genuinely still open, want 1", got)
	}
	if got := obstest.GaugeValue(t, "active_streams", nil); got != 1 {
		t.Fatalf("active_streams gauge = %v while the stream is genuinely still open, want 1", got)
	}

	close(release)

	// The held connection ends without ever sending [DONE] once released
	// (fakeupstream's own hold has nothing further scripted to send), so
	// this server's own stream classifies it as truncated and finishes with
	// its own terminator; draining the rest of the body waits for exactly
	// that to happen.
	if _, err := io.Copy(io.Discard, res.Body); err != nil {
		t.Fatalf("drain remaining body: %v", err)
	}

	if got := gate.Active(); got != 0 {
		t.Fatalf("StreamGate.Active() = %d once the stream has fully ended, want 0", got)
	}
	if got := obstest.GaugeValue(t, "active_streams", nil); got != 0 {
		t.Fatalf("active_streams gauge = %v once the stream has fully ended, want 0", got)
	}
}

// --- length finish reason -> incomplete, not completed ---

// TestCreateStreamingLengthFinishReasonProducesIncompleteStatus proves the
// DEFAULT branch of createStreaming's own terminal switch - a clean [DONE],
// no disconnect, no upstream error - still reports the real outcome
// StatusFromFinishReason computes, rather than a status this file merely
// assumes: fakeupstream.ModelLength ends with finish_reason "length", which
// must read back as incomplete/max_output_tokens on the wire and in the
// store, not completed.
func TestCreateStreamingLengthFinishReasonProducesIncompleteStatus(t *testing.T) {
	_, upURL := startFakeUpstream(t)
	st := newSyncStore()
	s := newCreateStreamTestServer(t, upURL, st, nil)

	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	body := fmt.Sprintf(`{"model":%q,"store":true,"stream":true,"input":[{"role":"user","content":"go on"}]}`, fakeupstream.ModelLength)
	httpReq, err := http.NewRequest(http.MethodPost, hs.URL+"/v1/responses", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+goodBearer)
	res, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("http request: %v", err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", res.StatusCode, raw)
	}
	events := parseSSE(t, string(raw))
	if len(events) < 2 {
		t.Fatalf("too few events parsed: %d (body=%s)", len(events), raw)
	}
	terminator := events[len(events)-2]
	if terminator.Type != translate.EventResponseIncomplete {
		t.Fatalf("terminating event type = %q, want %q", terminator.Type, translate.EventResponseIncomplete)
	}
	resp := decodeResponse(t, terminator)
	if resp.Status != translate.StatusIncomplete {
		t.Fatalf("terminal response.status = %q, want %q", resp.Status, translate.StatusIncomplete)
	}
	if resp.IncompleteDetails == nil || resp.IncompleteDetails.Reason != translate.IncompleteReasonMaxOutputTokens {
		t.Fatalf("terminal response.incomplete_details = %+v, want reason %q", resp.IncompleteDetails, translate.IncompleteReasonMaxOutputTokens)
	}
	if resp.Error != nil {
		t.Fatalf("terminal response.error = %+v, want nil: incomplete is not a failure", resp.Error)
	}

	st.waitForFinishTurn(t)
	gotStatus := st.lastStatus()
	if gotStatus.Status != store.StatusIncomplete {
		t.Fatalf("stored Status = %q, want %q", gotStatus.Status, store.StatusIncomplete)
	}
	if len(gotStatus.IncompleteDetails) == 0 {
		t.Fatal("stored IncompleteDetails is empty, want the same reason the client received")
	}
	var details translate.IncompleteDetails
	if err := json.Unmarshal(gotStatus.IncompleteDetails, &details); err != nil {
		t.Fatalf("decode stored incomplete_details: %v (raw=%s)", err, gotStatus.IncompleteDetails)
	}
	if details.Reason != translate.IncompleteReasonMaxOutputTokens {
		t.Fatalf("stored incomplete_details.reason = %q, want %q", details.Reason, translate.IncompleteReasonMaxOutputTokens)
	}
}

// --- store:false streams touch no store call and schedule no persistence ---

// TestCreateStreamingStoreFalseNeverTouchesStoreOrSchedulesPersistence
// mirrors the non-streaming path's own "store:false touches no store call"
// discipline: testpg.PanicStore panics on ANY store method call at all, so
// a passing run proves none was made, not merely that the ones this test
// happened to think of were skipped. ActivePersistence staying at zero
// throughout additionally proves createStreaming never even SCHEDULES a
// detached finishTurn goroutine for a store:false turn - a wasted (if
// harmless) goroutine finishTurn's own internal guard would otherwise still
// have to absorb on every such request.
func TestCreateStreamingStoreFalseNeverTouchesStoreOrSchedulesPersistence(t *testing.T) {
	_, upURL := startFakeUpstream(t)
	s := newCreateStreamTestServer(t, upURL, testpg.PanicStore{}, nil)

	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	body := fmt.Sprintf(`{"model":%q,"store":false,"stream":true,"input":[{"role":"user","content":"hi"}]}`, fakeupstream.ModelText)
	httpReq, err := http.NewRequest(http.MethodPost, hs.URL+"/v1/responses", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+goodBearer)
	res, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("http request: %v", err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", res.StatusCode, raw)
	}
	events := parseSSE(t, string(raw))
	completed := decodeResponse(t, events[len(events)-2])
	if completed.Status != translate.StatusCompleted {
		t.Fatalf("response.status = %q, want %q", completed.Status, translate.StatusCompleted)
	}
	if completed.Store {
		t.Fatalf("response.store = %v, want false", completed.Store)
	}

	drainCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if remaining := s.DrainPersistence(drainCtx); remaining != 0 {
		t.Fatalf("DrainPersistence abandoned %d goroutines, want 0", remaining)
	}
	// ScheduledPersistence, not ActivePersistence: a store:false turn's own
	// finishTurn (if it were ever scheduled at all) returns almost
	// instantly - it does nothing but check t.Req.Store and bail - so a
	// concurrency sample taken after the request has already finished can
	// read 0 whether or not schedulePersist was ever called, racing the
	// very thing this test exists to prove never happens. Scheduled is
	// monotonic and counts the call itself, not how long its goroutine
	// happened to still be running when this line executes, so this holds
	// with no sleep and no timing assumption either way.
	if got := s.ScheduledPersistence(); got != 0 {
		t.Fatalf("ScheduledPersistence() = %d, want 0: a store:false stream must never call schedulePersist at all", got)
	}
}

// --- reasoning content streams through the same accumulator wiring ---

// TestCreateStreamingReasoningScenarioEmitsReasoningEventFamily proves
// createStreaming's own AccumulatorOptions wiring - specifically
// ReasoningMode, read off the configured upstream client rather than left
// at the accumulator's zero value - actually reaches the accumulator: a
// reasoning_content delta must produce BOTH the reasoning_summary_text and
// reasoning_text event families (see the accumulator's own THE TWO
// REASONING FAMILIES rule), not merely visible answer text, and the
// completed response's own output must carry the reasoning item ahead of
// the message item.
func TestCreateStreamingReasoningScenarioEmitsReasoningEventFamily(t *testing.T) {
	_, upURL := startFakeUpstream(t)
	s := newCreateStreamTestServer(t, upURL, testpg.PanicStore{}, nil)

	hs := httptest.NewServer(s.Handler())
	t.Cleanup(hs.Close)

	body := fmt.Sprintf(`{"model":%q,"store":false,"stream":true,"input":[{"role":"user","content":"why?"}]}`, fakeupstream.ModelReasoning)
	httpReq, err := http.NewRequest(http.MethodPost, hs.URL+"/v1/responses", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+goodBearer)
	res, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("http request: %v", err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", res.StatusCode, raw)
	}
	events := parseSSE(t, string(raw))

	const wantReasoning = "Considering the request before answering."
	var gotSummaryDelta, gotTextDelta string
	for _, e := range events {
		switch e.Type {
		case translate.EventReasoningSummaryTextDelta:
			var d string
			decodeField(t, e, "delta", &d)
			gotSummaryDelta += d
		case translate.EventReasoningTextDelta:
			var d string
			decodeField(t, e, "delta", &d)
			gotTextDelta += d
		}
	}
	if gotSummaryDelta != wantReasoning {
		t.Fatalf("accumulated reasoning_summary_text.delta = %q, want %q", gotSummaryDelta, wantReasoning)
	}
	if gotTextDelta != wantReasoning {
		t.Fatalf("accumulated reasoning_text.delta = %q, want %q: both reasoning event families must carry the full text", gotTextDelta, wantReasoning)
	}

	completed := decodeResponse(t, events[len(events)-2])
	if completed.Status != translate.StatusCompleted {
		t.Fatalf("response.status = %q, want %q", completed.Status, translate.StatusCompleted)
	}
	if len(completed.Output) != 2 || completed.Output[0].Reasoning == nil || completed.Output[1].Message == nil {
		t.Fatalf("response.output = %+v, want [reasoning, message]", completed.Output)
	}
	if len(completed.Output[0].Reasoning.Summary) != 1 || completed.Output[0].Reasoning.Summary[0].Text != wantReasoning {
		t.Fatalf("output[0] reasoning summary = %+v, want one part carrying %q", completed.Output[0].Reasoning.Summary, wantReasoning)
	}
	const wantAnswer = "Here is the answer."
	if len(completed.Output[1].Message.Content) != 1 || completed.Output[1].Message.Content[0].Text != wantAnswer {
		t.Fatalf("output[1] message content = %+v, want one part carrying %q", completed.Output[1].Message.Content, wantAnswer)
	}
}

// --- the fallback terminator Close synthesises on a healthy connection ---

// TestCreateStreamingSentinelOnlyWriteFailureCountsAsDisconnectAndIsLogged
// is the narrow probe I3 exists for: a client that received every real
// event, including the actual terminator, and then vanished in the instant
// before the trailing [DONE] sentinel went out. That last write happens
// inside the deferred Close call, after every other call site in this
// function has already returned - a bare `defer emitter.Close()` with no
// error handling of its own would let this exact failure vanish with
// nothing counted and nothing logged.
func TestCreateStreamingSentinelOnlyWriteFailureCountsAsDisconnectAndIsLogged(t *testing.T) {
	_, upURL := startFakeUpstream(t)
	st := newSyncStore()
	s := newCreateStreamTestServer(t, upURL, st, nil)

	disconnectBefore := obstest.CounterValue(t, "client_disconnect_midstream_total", nil)
	reasonBefore := obstest.CounterValue(t, "stream_terminations_total", map[string]string{"reason": obs.TerminationClientDisconnect})

	body := fmt.Sprintf(`{"model":%q,"store":true,"stream":true,"input":[{"role":"user","content":"hi"}]}`, fakeupstream.ModelText)
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+goodBearer)

	// Allows exactly the 9 real SSE events fakeupstream.ModelText's own
	// textScenario produces - including the real response.completed
	// terminator - then fails only the 10th write, the [DONE] sentinel
	// itself.
	fw := newFailAfterWriter(9)
	s.Handler().ServeHTTP(fw, req)

	if fw.writes != 10 {
		t.Fatalf("writer saw %d Write calls, want exactly 10 (9 real events, then the one sentinel write that fails)", fw.writes)
	}
	if !bytes.Contains(fw.buf.Bytes(), []byte(translate.EventResponseCompleted)) {
		t.Fatalf("the real terminator never reached the client at all: %s", fw.buf.Bytes())
	}
	if bytes.Contains(fw.buf.Bytes(), []byte("[DONE]")) {
		t.Fatal("the [DONE] sentinel is present in the client's own buffer even though its write was scripted to fail")
	}

	disconnectAfter := obstest.CounterValue(t, "client_disconnect_midstream_total", nil)
	if disconnectAfter != disconnectBefore+1 {
		t.Fatalf("client_disconnect_midstream_total = %v, want %v: a failed sentinel write is the one signal a deferred, error-discarding Close would otherwise lose entirely", disconnectAfter, disconnectBefore+1)
	}
	reasonAfter := obstest.CounterValue(t, "stream_terminations_total", map[string]string{"reason": obs.TerminationClientDisconnect})
	if reasonAfter != reasonBefore+1 {
		t.Fatalf("stream_terminations_total{reason=client_disconnect} = %v, want %v", reasonAfter, reasonBefore+1)
	}

	// The turn's own outcome was already decided, correctly, by the
	// terminator that DID reach the client before the sentinel write
	// failed: schedulePersist runs synchronously inside terminate, before
	// the deferred Close (and its own possible failure) is ever reached,
	// so a lost sentinel does not retroactively change what gets persisted.
	st.waitForFinishTurn(t)
	gotStatus := st.lastStatus()
	if gotStatus.Status != store.StatusCompleted {
		t.Fatalf("stored Status = %q, want %q: the client already received the real, successful terminator before the sentinel write failed", gotStatus.Status, store.StatusCompleted)
	}
}

// TestFallbackStreamPayloadCarriesAWrappedFailedSnapshotNotABareError drives
// the exact mechanism createStreaming wires into Emitter.FallbackPayload
// (fallbackStreamPayload itself, not a re-implementation of it) through the
// one path that actually reaches it: Close running with no terminator ever
// emitted, the shape a handler that returned early or panicked on an
// otherwise healthy connection leaves behind. Without the
// ResponseSnapshotPayload wrapping this function applies, the synthesised
// frame's fields would splice straight to the top level with no "response"
// key at all - a client cannot read a response object that was never
// there - and without a genuinely failed status and a real error object to
// match the response.failed event type Close always uses for it, a client
// that DOES receive the frame reads a status field that disagrees with the
// event carrying it.
func TestFallbackStreamPayloadCarriesAWrappedFailedSnapshotNotABareError(t *testing.T) {
	tr := &turn{
		ID: "resp_fallback_1", OwnerID: "owner-1", Bearer: "bearer-1",
		CreatedAt: time.Now().UTC(),
		Req:       &createRequest{Store: false, Stream: true, Req: &translate.ResponseRequest{Model: "fallback-model"}},
		Assemble:  translate.AssembleOptions{ID: "resp_fallback_1", Model: "fallback-model"},
	}

	unterminatedBefore := obstest.CounterValue(t, "streams_unterminated_total", nil)

	rec := httptest.NewRecorder()
	emitter := NewEmitter(rec, nil)
	emitter.FallbackPayload = (&Server{}).fallbackStreamPayload(tr)

	// No Emit call at all before Close: this is exactly the "the handler
	// never reached its own terminal switch" shape on a connection nothing
	// has yet reported broken - Close has no real terminator to work from
	// and must synthesise its entire wire output from FallbackPayload alone.
	if err := emitter.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// The positive control for streams_unterminated_total's own gate
	// (sse.go's Close checks e.writeErr == nil before counting): nothing
	// here ever failed a write, so this genuinely is the "something in
	// this server itself is broken" shape that counter exists to flag,
	// unlike a client disconnect, which must NOT move it.
	if got := obstest.CounterValue(t, "streams_unterminated_total", nil); got != unterminatedBefore+1 {
		t.Fatalf("streams_unterminated_total = %v, want %v: a handler reaching Close with no write ever failed and no terminator ever emitted is exactly the bug shape this counter exists to catch", got, unterminatedBefore+1)
	}

	events := parseSSE(t, rec.Body.String())
	if len(events) != 2 {
		t.Fatalf("events = %+v, want exactly 2 (the synthesised terminator, then [DONE]) (body=%s)", events, rec.Body.Bytes())
	}
	terminator := events[0]
	if terminator.Type != translate.EventResponseFailed {
		t.Fatalf("synthesised terminator type = %q, want %q", terminator.Type, translate.EventResponseFailed)
	}
	if terminator.Seq != 1 {
		t.Fatalf("synthesised terminator sequence_number = %d, want 1", terminator.Seq)
	}
	if _, ok := terminator.Fields["response"]; !ok {
		t.Fatalf("synthesised terminator carries no \"response\" key at all: %s", rec.Body.Bytes())
	}

	resp := decodeResponse(t, terminator)
	if resp.ID != tr.ID {
		t.Fatalf("response.id = %q, want %q", resp.ID, tr.ID)
	}
	if resp.Status != translate.StatusFailed {
		t.Fatalf("response.status = %q, want %q: the synthesised terminator's own event type is response.failed, and its payload must not disagree", resp.Status, translate.StatusFailed)
	}
	if resp.Error == nil || resp.Error.Code != translate.CodeServerError || resp.Error.Message == "" {
		t.Fatalf("response.error = %+v, want a real server_error object with a non-empty message, not nil", resp.Error)
	}

	if events[1].Type != "[DONE]" {
		t.Fatalf("last frame type = %q, want the [DONE] sentinel", events[1].Type)
	}
}
