//go:build integration

// This file proves sealed reasoning end to end, against a real Postgres and
// a real fake upstream, on top of the crypto-level adversarial coverage
// internal/sealed's own suite already carries and the injection-level
// coverage internal/translate's UnsealReasoning tests already carry: what
// this layer adds is the wiring between them — that a client's own
// include, a configured (or absent) sealer, and the tenancy this service
// already enforces everywhere else all combine into the one client-visible
// behaviour that actually matters, and that the store:false replay path
// this whole feature exists for produces the identical conversation the
// stored path would have.
package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
	"github.com/stateful-responses/stateful-responses-server/internal/sealed"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/store/testpg"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

// fakeReasoningHandler drives fakeupstream's own registered "fake-reasoning"
// scenario: a reasoning_content delta ("Considering the request before
// answering.") followed by a content delta, the one scripted behaviour in
// this tree that actually produces a reasoning output item for a test to
// seal.
var fakeReasoningHandler = fakeupstream.Default().ServeHTTP

// testSealer builds a *sealed.Sealer with two keys, "k1" active, matching
// internal/sealed's own test fixtures so a fixture failure in either
// package's suite points at the same 32 bytes rather than two unrelated
// ones that merely happen to both be wrong.
func testSealer(t testing.TB) *sealed.Sealer {
	t.Helper()
	s, err := sealed.NewSealer(map[string][]byte{
		"k1": []byte("0123456789abcdef0123456789abcdef"),
		"k2": []byte("fedcba9876543210fedcba9876543210"),
	}, "k1")
	if err != nil {
		t.Fatalf("testSealer: NewSealer: %v", err)
	}
	return s
}

// newSealedIntegrationServer is newIntegrationServer plus a configured
// Sealer, for the one suite in this package that needs sealed reasoning
// turned on. newIntegrationServer itself is left untouched — every other
// integration test in this package must keep exercising the "no sealer
// configured" shape, which is also this feature's own off switch.
func newSealedIntegrationServer(t testing.TB, st store.Store, up *upstream.Client, sealer *sealed.Sealer) *Server {
	t.Helper()
	return New(Deps{
		Logger: testLogger(t), Auth: testAuth(t), Store: storeHandleFor(st), Upstream: up, Sealer: sealer,
		MaxRequestBytes:  8 << 20,
		SnapshotInterval: productionSnapshotInterval,
		MaxChainDepth:    defaultMaxChainDepth,
		MaxHistoryItems:  defaultMaxHistoryItems,
		PrefixWalkDepth:  defaultPrefixWalkDepth,
	})
}

// reasoningItems pulls every output item of type "reasoning" out of a
// decoded create-response body, failing loudly if the scenario that is
// supposed to produce one did not: a setup that silently produced zero
// reasoning items would let every assertion below vacuously pass over an
// empty slice.
func reasoningItems(t *testing.T, body []byte) []map[string]any {
	t.Helper()
	var resp struct {
		Output []map[string]any `json:"output"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("decode response: %v: %s", err, body)
	}
	var out []map[string]any
	for _, item := range resp.Output {
		if item["type"] == "reasoning" {
			out = append(out, item)
		}
	}
	if len(out) == 0 {
		t.Fatalf("upstream scenario fake-reasoning must produce a reasoning item: %s", body)
	}
	return out
}

func TestEncryptedContentAbsentWithoutInclude(t *testing.T) {
	db := testpg.Open(t)
	h := newSealedIntegrationServer(t, db.Store, newFakeUpstream(t, fakeReasoningHandler), testSealer(t)).Handler()

	rec := doJSON(t, h, http.MethodPost, "/v1/responses",
		fmt.Sprintf(`{"model":%q,"input":"hi","store":true}`, fakeupstream.ModelReasoning), testBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "encrypted_content") {
		t.Fatalf("encrypted_content must appear only when the client asks for it: %s", rec.Body.String())
	}
	for _, item := range reasoningItems(t, rec.Body.Bytes()) {
		if _, ok := item["encrypted_content"]; ok {
			t.Fatalf("reasoning item carries encrypted_content without include: %v", item)
		}
	}
}

// TestEncryptedContentPresentWithInclude is the positive case: a sealer
// configured, the client asking for it, on a request that also happens to
// carry store:true (proving sealing is gated on include, not on
// store:false — a client can legitimately want both). It checks a real
// token shape, AND — this is the confidentiality property the feature
// exists for, not a cosmetic detail — that neither content nor summary
// carries the plaintext reasoning text anywhere in the response body.
// This service mirrors every reasoning fragment into both fields
// identically (there is no separate summariser), so a summary field left
// populated would hand the client the exact chain of thought the token
// exists to keep off the wire, defeating the whole feature; see
// sealReasoningItem's own doc comment for the full reasoning. A sealed
// item's summary is therefore empty, not merely absent, and that is
// checked directly against the known plaintext rather than only against
// "is the array non-empty" (an empty array read as "no summary content" is
// exactly as compatible with a real, non-empty-but-different summary a
// future summariser might one day add — this assertion must survive that
// change too).
func TestEncryptedContentPresentWithInclude(t *testing.T) {
	db := testpg.Open(t)
	h := newSealedIntegrationServer(t, db.Store, newFakeUpstream(t, fakeReasoningHandler), testSealer(t)).Handler()

	rec := doJSON(t, h, http.MethodPost, "/v1/responses",
		fmt.Sprintf(`{"model":%q,"input":"hi","store":true,"include":[%q]}`,
			fakeupstream.ModelReasoning, translate.IncludeReasoningEncryptedContent),
		testBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	const plaintext = "Considering the request before answering."
	if strings.Contains(rec.Body.String(), plaintext) {
		t.Fatalf("the sealed response body contains the plaintext reasoning text in the clear: %s", rec.Body.String())
	}
	for _, item := range reasoningItems(t, rec.Body.Bytes()) {
		tok, _ := item["encrypted_content"].(string)
		if tok == "" {
			t.Fatalf("include was requested, so every reasoning item needs a token: %v", item)
		}
		if !strings.HasPrefix(tok, "k1.") {
			t.Fatalf("token %q must carry the active key id prefix so rotation stays readable", tok)
		}
		if summary, ok := item["summary"]; !ok {
			t.Fatalf("sealed reasoning item carries no summary key at all, want an explicit empty array: %v", item)
		} else if arr, _ := summary.([]any); len(arr) != 0 {
			t.Fatalf("sealed reasoning item's summary is not empty: %v", summary)
		}
		if content, ok := item["content"]; ok {
			t.Fatalf("sealed reasoning item still carries raw content on the wire: %v", content)
		}
	}
}

// TestForeignSealIsDroppedNotFatal replays a genuinely valid token under
// an item id it was never sealed for: the AAD's item half no longer
// matches, so it must not open, and a turn that received it must still
// complete — a client that echoed a token in good faith after this
// service's own id happened to change underneath it (or simply made a
// mistake) did nothing that deserves a failed request.
func TestForeignSealIsDroppedNotFatal(t *testing.T) {
	db := testpg.Open(t)
	h := newSealedIntegrationServer(t, db.Store, newFakeUpstream(t, fakeReasoningHandler), testSealer(t)).Handler()

	rec := doJSON(t, h, http.MethodPost, "/v1/responses",
		fmt.Sprintf(`{"model":%q,"input":"hi","store":true,"include":[%q]}`,
			fakeupstream.ModelReasoning, translate.IncludeReasoningEncryptedContent),
		testBearer)
	tok, _ := reasoningItems(t, rec.Body.Bytes())[0]["encrypted_content"].(string)

	before := obstest.CounterValue(t, "unknown_item_type_total", map[string]string{"type": "reasoning"})
	unsealBefore := obstest.CounterValue(t, "reasoning_unseal_failed_total", nil)

	body := fmt.Sprintf(`{"model":%q,"store":false,"input":[`, fakeupstream.ModelReasoning) +
		`{"type":"reasoning","id":"rs_FOREIGN0000000000000000000","summary":[],"encrypted_content":"` + tok + `"},` +
		`{"type":"message","role":"user","content":"and now?"}]}`
	rec = doJSON(t, h, http.MethodPost, "/v1/responses", body, testBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("an unopenable seal must degrade, not fail the turn: %d %s", rec.Code, rec.Body.String())
	}
	if got := obstest.CounterValue(t, "unknown_item_type_total", map[string]string{"type": "reasoning"}); got != before {
		t.Fatalf("the item type was known and only its seal was not, so unknown_item_type_total must not move: %v -> %v", before, got)
	}
	if got := obstest.CounterValue(t, "reasoning_unseal_failed_total", nil); got != unsealBefore+1 {
		t.Fatalf("reasoning_unseal_failed_total = %v, want %v: a dropped reasoning step must be visible on its own counter", got, unsealBefore+1)
	}
}

// TestCrossOwnerSealIsDroppedNotFatal is the tenancy-critical adversarial
// case: a token sealed for one owner, presented — with its own real item
// id, unmodified — by a genuinely different, authenticated owner. This
// must fail to open for the same reason a foreign previous_response_id
// already fails to resolve everywhere else in this package (see
// history.go's own owner-filtered chain walk): the wrong tenant gets
// treated as if the token were never valid at all, never as a comparison
// this layer could forget to run, because the rejection lives in the AEAD
// tag itself (internal/sealed.AAD).
func TestCrossOwnerSealIsDroppedNotFatal(t *testing.T) {
	db := testpg.Open(t)
	sealer := testSealer(t)
	h := newSealedIntegrationServer(t, db.Store, newFakeUpstream(t, fakeReasoningHandler), sealer).Handler()

	rec := doJSON(t, h, http.MethodPost, "/v1/responses",
		fmt.Sprintf(`{"model":%q,"input":"hi","store":true,"include":[%q]}`,
			fakeupstream.ModelReasoning, translate.IncludeReasoningEncryptedContent),
		testBearer)
	item := reasoningItems(t, rec.Body.Bytes())[0]
	tok, _ := item["encrypted_content"].(string)
	itemID, _ := item["id"].(string)
	if tok == "" || itemID == "" {
		t.Fatalf("setup: expected a real token and item id, got %v", item)
	}

	unsealBefore := obstest.CounterValue(t, "reasoning_unseal_failed_total", nil)

	// otherBearer authenticates as a genuinely different owner (see
	// harness_integration_test.go's own testAuth); the item id is the
	// real one the token was actually sealed under, isolating the owner
	// mismatch as the one thing this request gets wrong.
	body := fmt.Sprintf(`{"model":%q,"store":false,"input":[`, fakeupstream.ModelReasoning) +
		`{"type":"reasoning","id":"` + itemID + `","summary":[],"encrypted_content":"` + tok + `"},` +
		`{"type":"message","role":"user","content":"and now?"}]}`
	rec = doJSON(t, h, http.MethodPost, "/v1/responses", body, otherBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("a cross-owner seal must degrade, not fail the turn: %d %s", rec.Code, rec.Body.String())
	}
	if got := obstest.CounterValue(t, "reasoning_unseal_failed_total", nil); got != unsealBefore+1 {
		t.Fatalf("reasoning_unseal_failed_total = %v, want %v", got, unsealBefore+1)
	}

	// The rightful owner's own request with the exact same token and item
	// id still opens: the rejection above is about otherBearer's owner
	// specifically, not a broken token. Checked against the counter, not
	// merely against a 200 status code — UnsealReasoning degrades a failed
	// open into the identical 200 the success case also produces, so a
	// status-only check here would pass just as well if the mutation
	// above the true owner's own AAD were broken too, proving nothing
	// about this specific call actually opening the token.
	trueOwnerUnsealBefore := obstest.CounterValue(t, "reasoning_unseal_failed_total", nil)
	rec = doJSON(t, h, http.MethodPost, "/v1/responses", body, testBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("the true owner's own replay of the same token failed: %d %s", rec.Code, rec.Body.String())
	}
	if got := obstest.CounterValue(t, "reasoning_unseal_failed_total", nil); got != trueOwnerUnsealBefore {
		t.Fatalf("reasoning_unseal_failed_total moved on the true owner's own replay (%v -> %v): the rejection above must be specific to the wrong owner, not to the token itself", trueOwnerUnsealBefore, got)
	}
}

// TestNoSealerConfiguredDegradesEncryptedContentGracefully is the
// deployment-off shape: a client that echoes an encrypted_content token
// against a server that has no reasoning seal keys configured at all (the
// ordinary newIntegrationServer, not the sealed variant) must still
// complete the turn, since nothing on this pod could ever have minted a
// genuine token to compare against.
func TestNoSealerConfiguredDegradesEncryptedContentGracefully(t *testing.T) {
	db := testpg.Open(t)
	h := newIntegrationServer(t, db.Store, newFakeUpstream(t, fakeReasoningHandler)).Handler()

	unsealBefore := obstest.CounterValue(t, "reasoning_unseal_failed_total", nil)

	body := fmt.Sprintf(`{"model":%q,"store":false,"input":[`, fakeupstream.ModelReasoning) +
		`{"type":"reasoning","id":"rs_whatever","summary":[],"encrypted_content":"k1.anything"},` +
		`{"type":"message","role":"user","content":"and now?"}]}`
	rec := doJSON(t, h, http.MethodPost, "/v1/responses", body, testBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: no sealer configured must degrade, not fail, an echoed token: %s", rec.Code, rec.Body.String())
	}
	if got := obstest.CounterValue(t, "reasoning_unseal_failed_total", nil); got != unsealBefore+1 {
		t.Fatalf("reasoning_unseal_failed_total = %v, want %v", got, unsealBefore+1)
	}
}

// TestOversizedEncryptedContentDroppedNotFatal drives the bounded-input
// property through the full HTTP stack rather than only internal/sealed's
// own unit tests: a client that sends a token far larger than any real
// reasoning text this deployment could ever have sealed must still get a
// clean, prompt 200 with that one item dropped, not a hang, a crash, or an
// oversized allocation the rest of the turn pays for.
func TestOversizedEncryptedContentDroppedNotFatal(t *testing.T) {
	db := testpg.Open(t)
	h := newSealedIntegrationServer(t, db.Store, newFakeUpstream(t, fakeReasoningHandler), testSealer(t)).Handler()

	huge := "k1." + strings.Repeat("A", 4<<20) // 4 MiB, far past any real reasoning token
	unsealBefore := obstest.CounterValue(t, "reasoning_unseal_failed_total", nil)

	body := fmt.Sprintf(`{"model":%q,"store":false,"input":[`, fakeupstream.ModelReasoning) +
		`{"type":"reasoning","id":"rs_oversized","summary":[],"encrypted_content":"` + huge + `"},` +
		`{"type":"message","role":"user","content":"and now?"}]}`
	rec := doJSON(t, h, http.MethodPost, "/v1/responses", body, testBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: an oversized token must degrade, not fail, the turn: %s", rec.Code, rec.Body.String())
	}
	if got := obstest.CounterValue(t, "reasoning_unseal_failed_total", nil); got != unsealBefore+1 {
		t.Fatalf("reasoning_unseal_failed_total = %v, want %v", got, unsealBefore+1)
	}
}

// TestSealingDoesNotCorruptStoredReasoningContent guards the aliasing
// hazard sealReasoningOutput's own doc comment describes: sealing must act
// on an independent copy of the wire response, never on the same
// *translate.ReasoningItem the caller is about to persist. This is a
// store:true turn that ALSO asks for encrypted_content — a legal, if
// unusual, combination — continued through previous_response_id, this
// service's own server-side replay path, which only ever works at all if
// the stored row still holds the real reasoning text. A sealing
// implementation that stripped Content in place, before persistence ran,
// would leave this turn's own history permanently unable to continue
// itself, the exact failure client-side sealing exists to avoid, this time
// self-inflicted on the stored path that was never supposed to need it.
func TestSealingDoesNotCorruptStoredReasoningContent(t *testing.T) {
	db := testpg.Open(t)
	fake := fakeupstream.Default()
	h := newSealedIntegrationServer(t, db.Store, newFakeUpstream(t, fake.ServeHTTP), testSealer(t)).Handler()

	rec1 := doJSON(t, h, http.MethodPost, "/v1/responses",
		fmt.Sprintf(`{"model":%q,"input":"hi","store":true,"include":[%q]}`,
			fakeupstream.ModelReasoning, translate.IncludeReasoningEncryptedContent),
		testBearer)
	if rec1.Code != http.StatusOK {
		t.Fatalf("turn 1: status = %d: %s", rec1.Code, rec1.Body.String())
	}
	var resp1 translate.Response
	if err := json.Unmarshal(rec1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("decode turn 1: %v", err)
	}
	// The wire response for turn 1 is sealed (its own contract, proven by
	// TestEncryptedContentPresentWithInclude); what this test cares about
	// is the ROW this service wrote for itself, not what it handed back.

	rec2 := doJSON(t, h, http.MethodPost, "/v1/responses",
		fmt.Sprintf(`{"model":%q,"input":"and now?","store":true,"previous_response_id":%q}`,
			fakeupstream.ModelReasoning, resp1.ID),
		testBearer)
	if rec2.Code != http.StatusOK {
		t.Fatalf("turn 2: status = %d: %s", rec2.Code, rec2.Body.String())
	}

	last, ok := fake.LastRequest()
	if !ok {
		t.Fatal("fake upstream received no second request")
	}
	got := chatRequestReasoningContent(t, last.Body)
	if got == "" {
		t.Fatal("turn 2's own upstream prompt carries no reasoning_content at all: sealing turn 1's wire response corrupted the stored row this replay depends on")
	}
	const want = "Considering the request before answering."
	if got != want {
		t.Fatalf("turn 2 upstream reasoning_content = %q, want %q", got, want)
	}
}

// --- the streaming path: every reasoning-carrying event, not only the
// terminal one, must never carry plaintext once sealing is active, and the
// event a real SDK actually builds its item store from must carry a real,
// openable token. ---

// TestStreamingEncryptedContentLeaksNoPlaintextAnywhereInTheStream drives a
// real streaming turn with sealing active and scans the ENTIRE raw SSE
// body — not one named event, every frame the accumulator ever produced —
// for the known plaintext reasoning text. Before sealStreamEvent existed,
// this failed: the same accumulator that eventually feeds the terminal,
// correctly-sealed response.completed snapshot also streams
// reasoning_summary_text.delta/done, reasoning_text.delta/done and
// reasoning_summary_part.added/done frames as the turn runs, all carrying
// the identical plaintext in the clear, well before sealing on the
// terminal snapshot alone would ever run.
func TestStreamingEncryptedContentLeaksNoPlaintextAnywhereInTheStream(t *testing.T) {
	db := testpg.Open(t)
	h := newSealedIntegrationServer(t, db.Store, newFakeUpstream(t, fakeReasoningHandler), testSealer(t)).Handler()

	rec := doJSON(t, h, http.MethodPost, "/v1/responses",
		fmt.Sprintf(`{"model":%q,"input":"hi","store":true,"stream":true,"include":[%q]}`,
			fakeupstream.ModelReasoning, translate.IncludeReasoningEncryptedContent),
		testBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}

	body := rec.Body.String()
	const plaintext = "Considering the request before answering."
	if strings.Contains(body, plaintext) {
		t.Fatalf("the raw SSE stream contains the plaintext reasoning text in the clear:\n%s", body)
	}

	frames := parseSSE(t, body)
	assertStreamContract(t, frames)

	// A stream that happened to never mention reasoning at all would also
	// pass the plaintext-absence check above, for the wrong reason: prove
	// sealing actually ran, on the specific event a real SDK's own item
	// store is built from (response.output_item.done — see
	// sealStreamEvent's own doc comment for why that event specifically
	// matters) and on the terminal snapshot.
	var sawItemDoneToken, sawTerminalToken bool
	for _, f := range frames {
		if f.Type == translate.EventOutputItemDone {
			if raw, ok := f.Fields["item"]; ok {
				var item map[string]any
				if err := json.Unmarshal(raw, &item); err == nil && item["type"] == "reasoning" {
					if tok, _ := item["encrypted_content"].(string); tok != "" {
						sawItemDoneToken = true
					}
					if _, hasContent := item["content"]; hasContent {
						t.Fatalf("response.output_item.done still carries raw content on a reasoning item: %v", item)
					}
					if summary, hasSummary := item["summary"].([]any); hasSummary && len(summary) != 0 {
						t.Fatalf("response.output_item.done still carries a non-empty summary on a sealed reasoning item: %v", item)
					}
				}
			}
		}
		if respRaw, ok := f.Fields["response"]; ok {
			var respFields map[string]json.RawMessage
			if err := json.Unmarshal(respRaw, &respFields); err == nil {
				if strings.Contains(string(respFields["output"]), "encrypted_content") {
					sawTerminalToken = true
				}
			}
		}
	}
	if !sawItemDoneToken {
		t.Fatal("no response.output_item.done event carried a reasoning item with encrypted_content: a real SDK builds its item store from that event, so the token must reach it, not only the terminal snapshot")
	}
	if !sawTerminalToken {
		t.Fatal("the terminal response snapshot's own output array never carried encrypted_content")
	}
}

// TestStreamingNeverSealsMutantWouldFailHere is intentionally the same
// scenario as TestStreamingEncryptedContentLeaksNoPlaintextAnywhereInTheStream
// with one addition: it asserts the plaintext-absence property on its own,
// in isolation, so removing sealStreamEvent's own call sites in
// create_stream.go — deleting the seal step from the streaming path
// entirely, as opposed to any narrower regression — fails exactly this
// test for exactly that reason, independent of whatever else changed.
func TestStreamingNeverSealsMutantWouldFailHere(t *testing.T) {
	db := testpg.Open(t)
	h := newSealedIntegrationServer(t, db.Store, newFakeUpstream(t, fakeReasoningHandler), testSealer(t)).Handler()

	rec := doJSON(t, h, http.MethodPost, "/v1/responses",
		fmt.Sprintf(`{"model":%q,"input":"hi","store":true,"stream":true,"include":[%q]}`,
			fakeupstream.ModelReasoning, translate.IncludeReasoningEncryptedContent),
		testBearer)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "Considering the request before answering.") {
		t.Fatal("a streaming turn with sealing active must never carry the plaintext reasoning text anywhere on the wire")
	}
}

// TestStreamingSealingDoesNotCorruptStoredReasoningContent is
// TestSealingDoesNotCorruptStoredReasoningContent for the streaming path:
// sealStreamEvent mutates the Item embedded in each event's own payload,
// which snapshotItem (accumulator.go) already builds as an independent
// copy per call site, so sealing an event's own item must never reach the
// SEPARATE snapshot acc.Items() later returns for persistence. A store:true
// streaming turn that also asks for encrypted_content is continued through
// previous_response_id, this service's own server-side replay path, which
// only works at all if the stored row still holds the real reasoning text.
func TestStreamingSealingDoesNotCorruptStoredReasoningContent(t *testing.T) {
	db := testpg.Open(t)
	fake := fakeupstream.Default()
	h := newSealedIntegrationServer(t, db.Store, newFakeUpstream(t, fake.ServeHTTP), testSealer(t)).Handler()

	rec1 := doJSON(t, h, http.MethodPost, "/v1/responses",
		fmt.Sprintf(`{"model":%q,"input":"hi","store":true,"stream":true,"include":[%q]}`,
			fakeupstream.ModelReasoning, translate.IncludeReasoningEncryptedContent),
		testBearer)
	if rec1.Code != http.StatusOK {
		t.Fatalf("turn 1: status = %d: %s", rec1.Code, rec1.Body.String())
	}
	frames := parseSSE(t, rec1.Body.String())
	assertStreamContract(t, frames)
	terminator := frames[len(frames)-2]
	respRaw, ok := terminator.Fields["response"]
	if !ok {
		t.Fatalf("terminator %q carries no response field", terminator.Type)
	}
	var resp1 translate.Response
	if err := json.Unmarshal(respRaw, &resp1); err != nil {
		t.Fatalf("decode terminal response: %v", err)
	}

	rec2 := doJSON(t, h, http.MethodPost, "/v1/responses",
		fmt.Sprintf(`{"model":%q,"input":"and now?","store":true,"previous_response_id":%q}`,
			fakeupstream.ModelReasoning, resp1.ID),
		testBearer)
	if rec2.Code != http.StatusOK {
		t.Fatalf("turn 2: status = %d: %s", rec2.Code, rec2.Body.String())
	}

	last, ok := fake.LastRequest()
	if !ok {
		t.Fatal("fake upstream received no second request")
	}
	got := chatRequestReasoningContent(t, last.Body)
	const want = "Considering the request before answering."
	if got != want {
		t.Fatalf("turn 2 upstream reasoning_content = %q, want %q: sealing turn 1's streaming events corrupted the stored row this replay depends on", got, want)
	}
}

// --- the functional requirement itself: a store:false client that gets
// sealed reasoning back and replays it must produce the exact same
// upstream prompt a store:true turn's own server-side replay would. ---

// chatRequestMessages decodes body as the /v1/chat/completions request this
// service sent upstream and returns its own "messages" field verbatim —
// the FULL rendered array, not one field pulled out of it. A caller
// compares this wholesale between two paths precisely because a divergence
// in message order, role, tool calls, or any other rendered field would be
// invisible to a check that only inspects one named field (see
// chatRequestReasoningContent below) but is exactly what "the two paths
// produce the same conversation" has to mean to be a meaningful claim.
// Byte-for-byte comparison is legitimate here, not merely convenient: this
// service already depends on its own chat message rendering being
// deterministic (render.go's PromptHash is built on exactly that
// assumption), so two renders of what is, by construction, the identical
// conversation must produce identical bytes or something in the render
// pipeline itself has a determinism bug this test should also catch.
func chatRequestMessages(t *testing.T, body json.RawMessage) json.RawMessage {
	t.Helper()
	var decoded struct {
		Messages json.RawMessage `json:"messages"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decode upstream chat request: %v: %s", err, body)
	}
	if len(decoded.Messages) == 0 {
		t.Fatalf("upstream chat request carries no messages field at all: %s", body)
	}
	return decoded.Messages
}

// chatRequestReasoningContent decodes body as the /v1/chat/completions request
// this service sent upstream and returns the assistant message's own
// reasoning_content field — empty if there is no such message, which a
// caller treats as a setup failure, not a legitimate empty reasoning turn,
// since the fake-reasoning scenario always produces one.
func chatRequestReasoningContent(t *testing.T, body json.RawMessage) string {
	t.Helper()
	var decoded struct {
		Messages []struct {
			Role             string `json:"role"`
			ReasoningContent string `json:"reasoning_content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decode upstream chat request: %v: %s", err, body)
	}
	for _, m := range decoded.Messages {
		if m.Role == translate.ChatRoleAssistant && m.ReasoningContent != "" {
			return m.ReasoningContent
		}
	}
	return ""
}

// TestSealedReplayProducesSameConversationAsStoredPath is the one test this
// whole feature exists to satisfy: if the two paths below ever disagree,
// sealed reasoning is decorative rather than functional. It drives the
// SAME two-turn conversation twice, against two servers sharing one real
// Postgres (the second server's own store:false turns never touch it, but
// nothing stops it being the same instance) — once entirely server-side
// via store:true and previous_response_id, once with nothing stored at
// all, the client instead echoing back exactly the output items a real
// SDK would have kept from turn one (its own sealed reasoning item and the
// assistant's text) as the whole of turn two's input — and asserts the
// /v1/chat/completions request BOTH turn twos actually sent upstream carried
// the SAME FULL RENDERED MESSAGES ARRAY, byte for byte, not merely the same
// reasoning_content field. Comparing one field would pass on a divergence
// in message order, role, or any other rendered field between the two
// paths; comparing the whole array is the assertion that actually proves
// the two paths produce the same conversation, which is this test's own
// name.
func TestSealedReplayProducesSameConversationAsStoredPath(t *testing.T) {
	db := testpg.Open(t)

	fakeStored := fakeupstream.Default()
	sStored := newIntegrationServer(t, db.Store, newFakeUpstream(t, fakeStored.ServeHTTP))

	fakeSealed := fakeupstream.Default()
	sSealed := newSealedIntegrationServer(t, db.Store, newFakeUpstream(t, fakeSealed.ServeHTTP), testSealer(t))

	// --- stored path: turn one produces and persists a reasoning item;
	// turn two continues it purely through previous_response_id, with no
	// item ever leaving this service's own storage.
	rec1 := doJSON(t, sStored.Handler(), http.MethodPost, "/v1/responses",
		fmt.Sprintf(`{"model":%q,"input":"hi","store":true}`, fakeupstream.ModelReasoning), testBearer)
	if rec1.Code != http.StatusOK {
		t.Fatalf("stored path turn 1: status = %d: %s", rec1.Code, rec1.Body.String())
	}
	var resp1 translate.Response
	if err := json.Unmarshal(rec1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("decode stored path turn 1: %v", err)
	}

	rec2 := doJSON(t, sStored.Handler(), http.MethodPost, "/v1/responses",
		fmt.Sprintf(`{"model":%q,"input":"and now?","store":true,"previous_response_id":%q}`,
			fakeupstream.ModelReasoning, resp1.ID),
		testBearer)
	if rec2.Code != http.StatusOK {
		t.Fatalf("stored path turn 2: status = %d: %s", rec2.Code, rec2.Body.String())
	}
	storedReq, ok := fakeStored.LastRequest()
	if !ok {
		t.Fatal("stored path: fake upstream received no second request")
	}
	storedReasoning := chatRequestReasoningContent(t, storedReq.Body)
	if storedReasoning == "" {
		t.Fatalf("stored path turn 2 sent no reasoning_content upstream at all: %s", storedReq.Body)
	}
	storedMessages := chatRequestMessages(t, storedReq.Body)

	// --- sealed store:false path: turn one asks for encrypted_content and
	// gets one back since nothing is stored server-side; turn two's whole
	// input is built by hand exactly the way a real client would build it
	// from turn one's own output — its own prior message, then turn one's
	// output items verbatim, then its new question.
	rec1b := doJSON(t, sSealed.Handler(), http.MethodPost, "/v1/responses",
		fmt.Sprintf(`{"model":%q,"input":"hi","store":false,"include":[%q]}`,
			fakeupstream.ModelReasoning, translate.IncludeReasoningEncryptedContent),
		testBearer)
	if rec1b.Code != http.StatusOK {
		t.Fatalf("sealed path turn 1: status = %d: %s", rec1b.Code, rec1b.Body.String())
	}
	var resp1b translate.Response
	if err := json.Unmarshal(rec1b.Body.Bytes(), &resp1b); err != nil {
		t.Fatalf("decode sealed path turn 1: %v", err)
	}
	if len(resp1b.Output) == 0 {
		t.Fatal("sealed path turn 1 produced no output items at all")
	}

	echoedOutput, err := json.Marshal(resp1b.Output)
	if err != nil {
		t.Fatalf("marshal turn 1 output for echo: %v", err)
	}
	var outputItems []json.RawMessage
	if err := json.Unmarshal(echoedOutput, &outputItems); err != nil {
		t.Fatalf("unmarshal turn 1 output as an array: %v", err)
	}

	inputEntries := append([]json.RawMessage{json.RawMessage(`{"role":"user","content":"hi"}`)}, outputItems...)
	inputEntries = append(inputEntries, json.RawMessage(`{"role":"user","content":"and now?"}`))
	inputRaw, err := json.Marshal(inputEntries)
	if err != nil {
		t.Fatalf("marshal turn 2 input: %v", err)
	}

	turn2Body, err := json.Marshal(map[string]any{
		"model": fakeupstream.ModelReasoning,
		"store": false,
		"input": json.RawMessage(inputRaw),
	})
	if err != nil {
		t.Fatalf("marshal turn 2 body: %v", err)
	}

	rec2b := doJSON(t, sSealed.Handler(), http.MethodPost, "/v1/responses", string(turn2Body), testBearer)
	if rec2b.Code != http.StatusOK {
		t.Fatalf("sealed path turn 2: status = %d: %s", rec2b.Code, rec2b.Body.String())
	}
	sealedReq, ok := fakeSealed.LastRequest()
	if !ok {
		t.Fatal("sealed path: fake upstream received no second request")
	}
	sealedReasoning := chatRequestReasoningContent(t, sealedReq.Body)

	if sealedReasoning == "" {
		t.Fatal("sealed path turn 2 sent no reasoning_content upstream at all: the unseal must have silently failed rather than succeeding on empty text")
	}
	if sealedReasoning != storedReasoning {
		t.Fatalf("sealed replay produced a different upstream prompt than the stored path:\n sealed = %q\n stored = %q",
			sealedReasoning, storedReasoning)
	}

	// The assertion that actually proves the two paths produce the same
	// conversation: the full rendered messages array, not one field of it.
	sealedMessages := chatRequestMessages(t, sealedReq.Body)
	if !bytes.Equal(sealedMessages, storedMessages) {
		t.Fatalf("sealed replay's own rendered messages array differs from the stored path's:\n sealed = %s\n stored = %s",
			sealedMessages, storedMessages)
	}
}

// --- retrieve paths: the same confidentiality property create already
// proves must also hold on GET /v1/responses/{id} and on
// GET /v1/responses/{id}/input_items, since a stored row's own reasoning
// text is always plaintext (see sealReasoningItems' own doc comment) and
// neither retrieve endpoint may hand that plaintext back once the turn it
// belongs to asked for it sealed. ---

// TestGetResponseReSealsStoredReasoning covers a store:true turn created
// with include:[reasoning.encrypted_content]: it seals its own wire
// response, but the row this service persists for itself keeps the real
// text — GET must reapply the identical rule create already did, not serve
// the stored plaintext straight back. The plaintext-absence check
// scans the WHOLE response body, not one named field: a check that only
// looked at "content" would miss the identical string reappearing under
// "summary" or anywhere else a future change might put it.
func TestGetResponseReSealsStoredReasoning(t *testing.T) {
	db := testpg.Open(t)
	h := newSealedIntegrationServer(t, db.Store, newFakeUpstream(t, fakeReasoningHandler), testSealer(t)).Handler()

	create := doJSON(t, h, http.MethodPost, "/v1/responses",
		fmt.Sprintf(`{"model":%q,"input":"hi","store":true,"include":[%q]}`,
			fakeupstream.ModelReasoning, translate.IncludeReasoningEncryptedContent),
		testBearer)
	if create.Code != http.StatusOK {
		t.Fatalf("create: status = %d: %s", create.Code, create.Body.String())
	}
	var created translate.Response
	if err := json.Unmarshal(create.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}

	const plaintext = "Considering the request before answering."
	if strings.Contains(create.Body.String(), plaintext) {
		t.Fatalf("setup: create response already leaks plaintext, test proves nothing: %s", create.Body.String())
	}

	get := doJSON(t, h, http.MethodGet, "/v1/responses/"+created.ID, "", testBearer)
	if get.Code != http.StatusOK {
		t.Fatalf("get: status = %d: %s", get.Code, get.Body.String())
	}
	if strings.Contains(get.Body.String(), plaintext) {
		t.Fatalf("GET /v1/responses/%s returns the stored plaintext reasoning text in the clear: %s", created.ID, get.Body.String())
	}

	for _, item := range reasoningItems(t, get.Body.Bytes()) {
		tok, _ := item["encrypted_content"].(string)
		if tok == "" {
			t.Fatalf("GET response reasoning item carries no encrypted_content, want a resealed token: %v", item)
		}
		if !strings.HasPrefix(tok, "k1.") {
			t.Fatalf("token %q must carry the active key id prefix: %v", tok, item)
		}
		if content, ok := item["content"]; ok {
			t.Fatalf("GET response reasoning item still carries raw content: %v", content)
		}
		if summary, ok := item["summary"]; !ok {
			t.Fatalf("GET response reasoning item carries no summary key at all, want an explicit empty array: %v", item)
		} else if arr, _ := summary.([]any); len(arr) != 0 {
			t.Fatalf("GET response reasoning item's summary is not empty: %v", summary)
		}
	}
}

// TestListInputItemsIsNotADecryptionOracle covers the more serious half of
// the same property: echoing a token the owner already holds into a
// store:true turn's own input, then reading that turn's own input_items,
// must not turn the token back into plaintext. Without resealing on this
// path, an owner
// holding ANY sealed token — including one minted on an unrelated store:false
// turn with no server-side relationship to this one at all, see
// unsealOpen's own doc comment on why that portability is otherwise
// accepted — could decrypt it at will through three ordinary requests.
func TestListInputItemsIsNotADecryptionOracle(t *testing.T) {
	db := testpg.Open(t)
	h := newSealedIntegrationServer(t, db.Store, newFakeUpstream(t, fakeReasoningHandler), testSealer(t)).Handler()

	// Turn 1: store:false, so nothing about this turn ever reaches storage;
	// the client's only artefact is the sealed token itself.
	rec1 := doJSON(t, h, http.MethodPost, "/v1/responses",
		fmt.Sprintf(`{"model":%q,"input":"hi","store":false,"include":[%q]}`,
			fakeupstream.ModelReasoning, translate.IncludeReasoningEncryptedContent),
		testBearer)
	if rec1.Code != http.StatusOK {
		t.Fatalf("turn 1: status = %d: %s", rec1.Code, rec1.Body.String())
	}
	item := reasoningItems(t, rec1.Body.Bytes())[0]
	tok, _ := item["encrypted_content"].(string)
	itemID, _ := item["id"].(string)
	if tok == "" || itemID == "" {
		t.Fatalf("setup: expected a real token and item id, got %v", item)
	}

	// Turn 2: store:true, echoing that exact token back as this turn's own
	// input — the oracle move: convince the server to persist a token the
	// client already holds, in the clear, then read it back.
	body := fmt.Sprintf(`{"model":%q,"store":true,"input":[`, fakeupstream.ModelReasoning) +
		`{"type":"reasoning","id":"` + itemID + `","summary":[],"encrypted_content":"` + tok + `"},` +
		`{"type":"message","role":"user","content":"and now?"}]}`
	rec2 := doJSON(t, h, http.MethodPost, "/v1/responses", body, testBearer)
	if rec2.Code != http.StatusOK {
		t.Fatalf("turn 2: status = %d: %s", rec2.Code, rec2.Body.String())
	}
	var turn2 translate.Response
	if err := json.Unmarshal(rec2.Body.Bytes(), &turn2); err != nil {
		t.Fatalf("decode turn 2: %v", err)
	}

	const plaintext = "Considering the request before answering."
	list := doJSON(t, h, http.MethodGet, "/v1/responses/"+turn2.ID+"/input_items", "", testBearer)
	if list.Code != http.StatusOK {
		t.Fatalf("list input items: status = %d: %s", list.Code, list.Body.String())
	}
	if strings.Contains(list.Body.String(), plaintext) {
		t.Fatalf("GET /v1/responses/%s/input_items decrypts an echoed token back to plaintext: %s", turn2.ID, list.Body.String())
	}

	var env struct {
		Data []map[string]any `json:"data"`
	}
	if err := json.Unmarshal(list.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode input_items envelope: %v", err)
	}
	var sawReasoning bool
	for _, it := range env.Data {
		if it["type"] != "reasoning" {
			continue
		}
		sawReasoning = true
		if content, ok := it["content"]; ok {
			t.Fatalf("input_items reasoning entry still carries raw content: %v", content)
		}
		if summary, ok := it["summary"].([]any); ok && len(summary) != 0 {
			t.Fatalf("input_items reasoning entry's summary is not empty: %v", it["summary"])
		}
		if got, _ := it["encrypted_content"].(string); got == "" {
			t.Fatalf("input_items reasoning entry carries no encrypted_content, want a resealed token: %v", it)
		}
	}
	if !sawReasoning {
		t.Fatal("setup: input_items carries no reasoning entry at all, test proves nothing")
	}
}
