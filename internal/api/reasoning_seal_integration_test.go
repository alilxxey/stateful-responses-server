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
// store:false — a client can legitimately want both). It checks the same
// three things TestEncryptedContentAbsentWithoutInclude's negative
// counterpart checks, the value each field actually holds, not merely
// whether a key is present: a real token shape, a preserved summary, and
// the raw content stripped so the wire response never hands back both the
// opaque replacement and the plaintext it exists to replace.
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
	for _, item := range reasoningItems(t, rec.Body.Bytes()) {
		tok, _ := item["encrypted_content"].(string)
		if tok == "" {
			t.Fatalf("include was requested, so every reasoning item needs a token: %v", item)
		}
		if !strings.HasPrefix(tok, "k1.") {
			t.Fatalf("token %q must carry the active key id prefix so rotation stays readable", tok)
		}
		// The plaintext summary the user sees is unchanged by sealing.
		summary, _ := item["summary"].([]any)
		if len(summary) == 0 {
			t.Fatalf("sealing must not strip the human-readable summary: %v", item)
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

// --- the functional requirement itself: a store:false client that gets
// sealed reasoning back and replays it must produce the exact same
// upstream prompt a store:true turn's own server-side replay would. ---

// chatRequestReasoningContent decodes body as the chat.completions request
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
// chat.completions request BOTH turn twos actually sent upstream carried
// the identical reasoning_content, byte for byte.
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
}
