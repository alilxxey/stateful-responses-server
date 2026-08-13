package api

import (
	"log/slog"
	"strings"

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
func (s *Server) unsealOpen(ownerID string) func(itemID, token string) ([]byte, error) {
	if s.deps.Sealer == nil {
		return nil
	}
	return func(itemID, token string) ([]byte, error) {
		return s.deps.Sealer.Open(sealed.AAD(ownerID, itemID), token)
	}
}

// sealReasoningOutput returns resp unchanged whenever there is nothing to
// seal: no sealer configured, the client never asked for
// reasoning.encrypted_content, or this turn simply produced no reasoning —
// the ordinary case, and the one that must cost nothing beyond the two
// checks above.
//
// Otherwise it returns a Response whose Output is a FRESH slice, and whose
// sealed reasoning items are FRESH *translate.ReasoningItem values, never
// the same slice or the same pointers resp.Output already holds. That
// independence is load-bearing, not style: resp.Output is built from the
// exact same items a caller is about to persist as this turn's own stored
// history (create_sync.go's translateCompletion and create_stream.go's
// streamOutcome both pass that slice to persistTurnOutcomeSync/finishTurn
// separately from resp itself), and the stored copy must keep its own
// plaintext Content — a store:true replay, and this same conversation's own
// next-turn prefix cache, both still need it. Mutating a reasoning item's
// Content in place to strip it for the wire response would strip it from
// the stored row too, since they are, until this function runs, the exact
// same struct.
func (s *Server) sealReasoningOutput(resp *translate.Response, ownerID string, wantsSeal bool) *translate.Response {
	if !wantsSeal || s.deps.Sealer == nil || len(resp.Output) == 0 {
		return resp
	}

	var sealedAny bool
	out := make([]translate.Item, len(resp.Output))
	for i, item := range resp.Output {
		out[i] = item
		if item.Reasoning == nil {
			continue
		}
		text := reasoningPlaintext(item.Reasoning)
		if text == "" {
			continue
		}

		aad := sealed.AAD(ownerID, item.Reasoning.ID)
		token, err := s.deps.Sealer.Seal(aad, []byte(text))
		if err != nil {
			// Only a crypto/rand failure reaches here (see internal/sealed's
			// own doc comment on Seal); this is this service's own trouble,
			// not the caller's, so the item is left sealed-less rather than
			// failing a turn the client otherwise received cleanly.
			s.log.Error("seal reasoning output: seal failed",
				slog.String("item_id", item.Reasoning.ID), slog.Any("error", err))
			continue
		}

		clone := *item.Reasoning
		// Content is the raw reasoning text the token exists to replace on
		// the wire: sending both would let a client that persists its own
		// full item objects for replay keep the exact plaintext this
		// mechanism is here to keep out of that store.
		clone.Content = nil
		clone.EncryptedContent = &token
		out[i] = translate.Item{Type: item.Type, Reasoning: &clone}
		sealedAny = true
	}
	if !sealedAny {
		return resp
	}

	result := *resp
	result.Output = out
	return &result
}

// reasoningPlaintext concatenates a reasoning item's own text fragments,
// mirroring internal/translate's own (unexported) reasoningText exactly:
// the two must agree, since the stored path renders history through that
// function and the sealed path must produce byte-identical prompts once
// its own token is later opened and replayed.
func reasoningPlaintext(r *translate.ReasoningItem) string {
	var b strings.Builder
	for _, part := range r.Content {
		b.WriteString(part.Text)
	}
	return b.String()
}
