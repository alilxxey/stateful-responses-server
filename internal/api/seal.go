package api

import (
	"log/slog"

	"github.com/stateful-responses/stateful-responses-server/internal/sealed"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
)

// unsealOpen builds the open callback internal/translate's UnsealReasoning
// takes: nil when this deployment has no sealer configured (UnsealReasoning
// treats a nil open exactly like every call failing, so a caller here never
// needs its own separate "is sealing on" branch), otherwise a closure that
// binds ownerID into the authenticated data on every call. ownerID, not the
// turn this echoed item happens to arrive on, is what makes a token
// portable across turns at all: a store:false client has no
// previous_response_id to carry the token's own originating response id
// forward, so only the caller's own authenticated identity and the item id
// it echoes back unchanged are guaranteed to still be known here.
//
// A token carries no notion of which conversation it was minted for beyond
// that: the same owner can lift a token minted on one turn and echo it into
// a turn with no server-side relationship to the first at all, and it still
// opens. This is an accepted limit, not an oversight — it buys an attacker
// nothing a same-owner replay into the SAME conversation would not already
// buy them (this service has always accepted plaintext reasoning content
// from a client's own input regardless), the tenancy boundary that actually
// matters is enforced by ownerID above, and there is no value the Responses
// input schema gives a client anywhere to echo a stronger binding back
// through even if this package wanted one. A token also carries no expiry:
// it stays replayable for as long as its key id remains configured, and key
// rotation (config.Reasoning.ActiveSealKey) is the only revocation this
// feature offers. Both are deliberate scope decisions for this milestone,
// not gaps left by accident.
func (s *Server) unsealOpen(ownerID string) func(itemID, token string) ([]byte, error) {
	if s.deps.Sealer == nil {
		return nil
	}
	return func(itemID, token string) ([]byte, error) {
		return s.deps.Sealer.Open(sealed.AAD(ownerID, itemID), token)
	}
}

// sealReasoningItem seals r's own text under ownerID and returns a FRESH
// *translate.ReasoningItem carrying the token, with BOTH Content and
// Summary cleared — never r itself, and never a partial redaction that
// clears one but not the other.
//
// # Why Summary is cleared, not merely Content
//
// A CLIENT INTEGRATOR READING THIS: when sealing is active, a reasoning
// item's summary is empty. This is deliberate, not a bug to route around.
// In the API this service's wire shape imitates, a reasoning item's summary
// is a genuinely SUMMARISED artefact, distinct from the encrypted field,
// and safe to show a client regardless of storage settings. That
// distinction does not hold here: this service has no summariser at all
// (see accumulator.go's "THE TWO REASONING FAMILIES" section) — every
// reasoning fragment is written into the summary builder and the content
// builder identically, so Summary is a verbatim copy of the same text
// Content holds, not an abbreviation of it. Clearing Content while leaving
// Summary in place would hand a client the exact plaintext chain of thought
// the token exists to keep off the wire, sitting in the very same JSON
// object as its own ciphertext — the confidentiality property sealing
// exists to provide would not merely be weakened, it would not exist at
// all. There is no invented summariser here to close that gap with: a
// client that renders "thinking…" from summary sees nothing for a sealed
// turn, and that silence is the correct, intended trade for a token this
// service is willing to hand back at all.
//
// ok is false, with item left nil, whenever there is no text worth sealing
// (r accumulated no Content at all — see translate.ReasoningItemText) or
// Seal itself failed (unreachable outside a broken entropy source; see
// Sealer.Seal's own doc comment). Either way the caller keeps whatever it
// already had rather than substituting a half-built item.
func (s *Server) sealReasoningItem(r *translate.ReasoningItem, ownerID string) (item *translate.ReasoningItem, ok bool) {
	text := translate.ReasoningItemText(r)
	if text == "" {
		return nil, false
	}

	token, err := s.deps.Sealer.Seal(sealed.AAD(ownerID, r.ID), []byte(text))
	if err != nil {
		// Only a crypto/rand failure reaches here (see internal/sealed's
		// own doc comment on Seal); this is this service's own trouble, not
		// the caller's, so the item is left sealed-less rather than failing
		// a turn the client otherwise received cleanly.
		s.log.Error("seal reasoning: seal failed", slog.String("item_id", r.ID), slog.Any("error", err))
		return nil, false
	}

	clone := *r
	clone.Content = nil
	clone.Summary = nil
	clone.EncryptedContent = &token
	return &clone, true
}

// sealReasoningItems seals every reasoning item in items that carries real
// text, into a FRESH slice with fresh *translate.ReasoningItem values (via
// sealReasoningItem) swapped in — never items itself, and never the same
// pointers items already holds. That independence is load-bearing, not
// style: every caller of this function shares its own slice with a stored
// or about-to-be-stored copy of the same items (resp.Output with the slice
// persist.go is about to write as this turn's own history on the create
// path; the rows outputItemsFromStored/listInputItems just decoded straight
// out of storage on a retrieve path), and the stored copy must keep its own
// plaintext Content and Summary — a store:true replay, and this same
// conversation's own next-turn prefix cache, both still need them. Mutating
// a reasoning item's fields in place to strip them for the wire response
// would strip them from the stored row too, since they are, until this
// function runs, the exact same struct.
//
// changed reports whether anything was actually swapped, so a caller that
// would otherwise copy a slice it is about to discard (sealReasoningOutput's
// own Response wrapper below) can return its input unchanged instead.
func (s *Server) sealReasoningItems(items []translate.Item, ownerID string) (out []translate.Item, changed bool) {
	out = make([]translate.Item, len(items))
	for i, item := range items {
		out[i] = item
		if item.Reasoning == nil {
			continue
		}
		sealedItem, ok := s.sealReasoningItem(item.Reasoning, ownerID)
		if !ok {
			continue
		}
		out[i] = translate.Item{Type: item.Type, Reasoning: sealedItem}
		changed = true
	}
	return out, changed
}

// sealReasoningInItems is sealReasoningItems gated the identical way every
// other sealing entry point is: nothing to do when there is no sealer
// configured, the turn this items slice belongs to never asked for
// reasoning.encrypted_content, or items itself carries nothing to seal.
// Shared by every reader of a response's own item rows — getResponse's
// rebuilt output, and listInputItems' own input rows, since a client can
// echo a reasoning item back as INPUT too — so retrieval can never apply the
// confidentiality rule on one of those paths and forget it on the other.
func (s *Server) sealReasoningInItems(items []translate.Item, ownerID string, wantsSeal bool) []translate.Item {
	if !wantsSeal || s.deps.Sealer == nil || len(items) == 0 {
		return items
	}
	out, changed := s.sealReasoningItems(items, ownerID)
	if !changed {
		return items
	}
	return out
}

// sealReasoningOutput returns resp unchanged whenever there is nothing to
// seal: no sealer configured, the client never asked for
// reasoning.encrypted_content, or this turn simply produced no reasoning —
// the ordinary case, and the one that must cost nothing beyond the two
// checks above. Otherwise it returns a Response whose Output is the fresh,
// independent slice sealReasoningItems built — see that function's own doc
// comment for why the independence from resp.Output's own backing array
// matters.
func (s *Server) sealReasoningOutput(resp *translate.Response, ownerID string, wantsSeal bool) *translate.Response {
	if !wantsSeal || s.deps.Sealer == nil || len(resp.Output) == 0 {
		return resp
	}

	out, changed := s.sealReasoningItems(resp.Output, ownerID)
	if !changed {
		return resp
	}

	result := *resp
	result.Output = out
	return &result
}

// sealStreamEvent seals or redacts one streaming event's own reasoning
// plaintext when sealing is active for this turn: the identical
// wantsSeal-and-configured-Sealer gate sealReasoningOutput uses, so a turn
// that never asked for encrypted_content streams exactly as it always has.
// Every event family that can carry a reasoning fragment is a case in the
// switch below — the two delta families, both "done" families, the summary
// part family, and the item snapshot embedded in
// output_item.added/output_item.done — so a family this function does not
// yet know about falls through to the default case, unchanged, rather than
// silently matching a case it does not belong to.
//
// # response.output_item.done is where the real token is minted
//
// closeReasoning (accumulator.go) only ever fires once a reasoning item's
// own text has stopped growing, so by the time output_item.done fires for
// it, sealReasoningItem has everything it needs to mint a genuine,
// immediately usable token — not merely to redact. That matters beyond
// symmetry with the non-streaming path: a real SDK's own local item store
// is built from output_item.done, not from the terminal response.completed
// snapshot, so a token that only appeared later would leave a streaming
// client with an item it can still see (however redacted) but can never
// actually replay — dead, not merely delayed. Every sibling event in the
// SAME closing batch — reasoning_summary_text.done,
// reasoning_summary_part.done, reasoning_text.done — carries that identical
// plaintext a moment earlier on the way to the same fate and is blanked,
// not sealed: none of those payloads has a field to carry a token in, and
// blanking is what keeps the plaintext its own sibling event is about to
// encrypt from having already reached the client one frame earlier.
// output_item.added and every delta already carry no complete text of
// their own (the item opens empty; a delta is one in-flight fragment, never
// the whole), so routing them through here is a no-op today and a
// correctness backstop against a future accumulator change that pre-fills
// either one.
func (s *Server) sealStreamEvent(ev translate.Event, ownerID string, wantsSeal bool) translate.Event {
	if !wantsSeal || s.deps.Sealer == nil {
		return ev
	}
	switch p := ev.Payload.(type) {
	case translate.OutputItemPayload:
		if p.Item.Reasoning == nil {
			return ev
		}
		sealedItem, ok := s.sealReasoningItem(p.Item.Reasoning, ownerID)
		if !ok {
			// Nothing accumulated yet (output_item.added, or an item that
			// closed carrying no text at all): the item already carries no
			// plaintext to redact.
			return ev
		}
		p.Item = translate.Item{Type: p.Item.Type, Reasoning: sealedItem}
		ev.Payload = p
		return ev
	case translate.ReasoningSummaryPartPayload:
		p.Part.Text = ""
		ev.Payload = p
		return ev
	case translate.ReasoningSummaryTextDeltaPayload:
		p.Delta = ""
		ev.Payload = p
		return ev
	case translate.ReasoningSummaryTextDonePayload:
		p.Text = ""
		ev.Payload = p
		return ev
	case translate.ReasoningTextDeltaPayload:
		p.Delta = ""
		ev.Payload = p
		return ev
	case translate.ReasoningTextDonePayload:
		p.Text = ""
		ev.Payload = p
		return ev
	default:
		return ev
	}
}
