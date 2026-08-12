package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
)

// resolvedHistory is the message array a follow-up turn appends its own new
// input onto, plus the bookkeeping later stages need once the render is
// done: what to extend (Messages), what to persist against (ParentResponseID),
// and what to observe (Items, ReusedBytes, FromPrefix, PrefixChainLen).
//
// Messages is handed onward exactly as resolveHistory built it, never
// re-rendered by a later stage: whichever call built it (AppendMessages, for
// the turn that follows this one) treats Messages as a stored prefix and
// derives its own open tool-call ids from scanning it (see
// translate.AppendMessages and unansweredCallIDs). That is the one rule this
// package pins for what happens when the materialised prefix already
// answered a call id the new turn's own input answers again: the prefix's
// answer stands. unansweredCallIDs only ever reports an id Messages itself
// leaves open, so a call already closed inside Messages can never be
// reopened by a later duplicate; RenderMessages treats that duplicate as a
// ghost (dropped, reported through OnUnknownCallID) instead of rendering a
// second answer that would shift every real tool result after it onto the
// wrong call. History resolution does not reimplement that rule, on
// purpose: it is translate's own contract, proven for every legal split of
// a conversation by its property tests, and duplicating it here would only
// create a second copy to keep in sync.
type resolvedHistory struct {
	Messages []translate.ChatMessage

	// Items is how many stored rows rebuildFromItems walked to produce
	// Messages. It stays 0 for a prefix-fast-path result: nothing counts
	// rows there, since nothing reads one.
	Items int

	// FromPrefix reports which rebuild mode actually produced Messages,
	// mirroring obs.RebuildFromPrefix/RebuildFromItems without repeating
	// their string values here.
	FromPrefix bool

	// ReusedBytes is len(MarshalMessages(Messages)): the wire size of
	// whatever this turn's own new input will be appended to, once the
	// caller also knows the full prompt's size and can turn the two into
	// obs.ObservePrefixReuse's ratio.
	ReusedBytes int

	// PrefixChainLen is how many prefix_blobs rows WalkPrefixChain walked
	// to build Messages. It stays 0 whenever FromPrefix is false: an
	// items rebuild never touches that chain at all.
	PrefixChainLen int

	// ParentResponseID is the previousID resolveHistory was called with,
	// echoed back so a caller building the next stored blob knows which
	// response to record as its parent without keeping the original
	// request field around separately. Nil exactly when previousID was
	// nil (a new conversation has no parent to record).
	ParentResponseID *string
}

// errStoreUnavailable is what every store-touching call in this file
// returns instead of dereferencing a nil store.Store. deps.Store is nil
// both when persistence was never configured at all (store:false is the
// only path that deployment ever serves) and, until a live handle replaces
// this field, during the window after a configured Postgres refuses its
// very first connection and a background goroutine keeps retrying it: the
// two cases are indistinguishable from inside this package today, but both
// deserve the same answer, "not available for this request," rather than a
// nil-interface method call's panic or silently treating a real, resolvable
// previous_response_id as if it could never exist.
var errStoreUnavailable = errors.New("api: persistence is not available for this request")

// errPrefixUnusable is rebuildFromPrefix's own "fall back to items" signal.
// It is never returned to a caller outside this file: resolveHistory checks
// for it with errors.Is and, on a match, retries through rebuildFromItems
// instead of surfacing it. Every other error rebuildFromPrefix returns is a
// genuine failure that resolveHistory propagates unchanged.
var errPrefixUnusable = errors.New("api: stored prefix chain is not usable")

// errHistoryBoundExceeded marks a configured limit (MaxChainDepth or
// MaxHistoryItems) that a real conversation actually reached. Wrapped with
// specifics at each call site rather than returned bare, so a caller can
// still recognise the class of failure with errors.Is while the message
// itself names which bound and by how much.
var errHistoryBoundExceeded = errors.New("api: history exceeds a configured bound")

// approxBytesPerToken turns a rendered byte count into a rough token count
// for HistoryDepth's "tokens" unit. This service has no tokenizer of its
// own and proxies to whatever OpenAI-compatible upstream a deployment
// points it at; the real count is whatever that upstream's own usage object
// reports once a completion actually returns, which is not knowable at
// history-resolution time, before any request has been sent. Reporting a
// constant-factor approximation here keeps the series populated with a
// number that is at least comparable across requests in the meantime,
// rather than a flat zero every request would otherwise share and that
// would read as "nothing was ever replayed" instead of "this number is only
// ever approximate."
const approxBytesPerToken = 4

func approxTokens(byteLen int) int {
	return byteLen / approxBytesPerToken
}

// store resolves the configured persistence layer, or a truthful error when
// none is available. This is the one place in this file that reads
// deps.Store directly; every other function below goes through it instead
// of touching the field itself, so a request that arrives before the store
// is ready answers with errStoreUnavailable rather than panicking on a nil
// interface or quietly treating history it cannot actually reach as if it
// did not exist.
func (s *Server) store() (store.Store, error) {
	if s.deps.Store == nil {
		return nil, errStoreUnavailable
	}
	return s.deps.Store, nil
}

// streamingFromContext reads the streaming flag a handler already recorded
// into ctx before history resolution runs (see requestState in context.go).
// resolveHistory only ever runs once a request body has been decoded far
// enough to know previous_response_id, and decoding that far always marks
// streaming first (see decodeCreate), so the state is ordinarily present.
// A context carrying no requestState at all — a test driving resolveHistory
// directly, with no request in play — has no truer answer than false, the
// same "not yet knowable through this call's own inputs" reasoning
// StartPhase(obs.PhaseAuth, false) and StartPhase(obs.PhaseValidate, false)
// already rely on earlier in the same request.
func streamingFromContext(ctx context.Context) bool {
	if st := requestStateFrom(ctx); st != nil {
		if streaming, ok := st.streamingSnapshot(); ok {
			return streaming
		}
	}
	return false
}

// chainDepthExceeded reports whether WalkResponseChain's own maxDepth bound,
// not the conversation's real root or a tenant boundary, is why chain stops
// where it does. The query behind WalkResponseChain caps its own result at
// maxDepth rows (queries/responses.sql's depth guard), so a chain shorter
// than that stopped on its own: either at a true root (PreviousResponseID
// nil) or at a tenant boundary WalkResponseChain already refuses to cross
// (see its own doc comment) — both are complete, legitimate answers, not a
// truncation. Only a chain that lands exactly on maxDepth rows AND whose
// last entry still names a parent is ambiguous: there may be more history
// beyond it, cut off by the bound before this layer could even learn
// whether the next hop belongs to this owner. Silently accepting that as
// "the whole conversation" would render a real turn's prompt as if the
// caller's own history simply stopped there, indistinguishable from a model
// that forgot everything before it — exactly what a configured bound must
// never produce quietly.
func chainDepthExceeded(chain []store.ChainEntry, maxDepth int) bool {
	if len(chain) != maxDepth {
		return false
	}
	return chain[len(chain)-1].PreviousResponseID != nil
}

// resolveHistory turns previousID into the message array a follow-up turn
// builds on. A nil previousID is a new conversation: there is no history to
// resolve, and this returns the zero resolvedHistory without touching the
// store at all.
//
// Otherwise it resolves the response first through GetResponse under the
// owner filter — what turns a foreign or missing identifier into 404 before
// any prefix blob or item row is ever read — then tries the prefix fast
// path (rebuildFromPrefix) and falls back to rebuilding from items
// (rebuildFromItems) whenever the fast path reports its own result is not
// usable. Both rebuild modes are timed as one obs.ObserveRebuild
// observation, by mode, and the resulting history size is recorded through
// obs.ObserveHistory once Messages is final.
func (s *Server) resolveHistory(ctx context.Context, ownerID string, previousID *string) (resolvedHistory, error) {
	if previousID == nil {
		return resolvedHistory{}, nil
	}

	timer := obs.StartPhase(obs.PhaseHistory, streamingFromContext(ctx))
	defer timer.Stop()

	st, err := s.store()
	if err != nil {
		return resolvedHistory{}, err
	}

	if _, err := st.GetResponse(ctx, ownerID, *previousID); err != nil {
		return resolvedHistory{}, fmt.Errorf("api: resolve history: get response: %w", err)
	}

	rebuildStart := time.Now()
	rh, err := s.rebuildFromPrefix(ctx, *previousID)
	mode := obs.RebuildFromPrefix
	if err != nil {
		if !errors.Is(err, errPrefixUnusable) {
			return resolvedHistory{}, err
		}
		mode = obs.RebuildFromItems

		chain, walkErr := st.WalkResponseChain(ctx, ownerID, *previousID, s.deps.MaxChainDepth)
		if walkErr != nil {
			return resolvedHistory{}, fmt.Errorf("api: resolve history: walk response chain: %w", walkErr)
		}
		if chainDepthExceeded(chain, s.deps.MaxChainDepth) {
			return resolvedHistory{}, fmt.Errorf("%w: response chain exceeds the configured max chain depth of %d",
				errHistoryBoundExceeded, s.deps.MaxChainDepth)
		}

		messages, items, buildErr := s.rebuildFromItems(ctx, ownerID, chain)
		if buildErr != nil {
			return resolvedHistory{}, buildErr
		}
		rh = resolvedHistory{Messages: messages, Items: items}
	}
	obs.ObserveRebuild(mode, time.Since(rebuildStart))

	rh.ParentResponseID = previousID

	reused, err := translate.MarshalMessages(rh.Messages)
	if err != nil {
		return resolvedHistory{}, fmt.Errorf("api: resolve history: marshal messages: %w", err)
	}
	rh.ReusedBytes = len(reused)

	obs.ObserveHistory(rh.Items, approxTokens(rh.ReusedBytes))

	return rh, nil
}

// rebuildFromPrefix replays id's own materialised prefix chain: the nearest
// snapshot plus every delta on top of it, in the apply order
// WalkPrefixChain already returns them in. Each blob decompresses and
// unmarshals independently and the results concatenate directly — a
// snapshot blob holds a whole rendered array, a delta blob holds only the
// suffix appended on top of its parent (see store.PrefixBlob), so
// concatenating them in apply order reconstructs the same array
// AppendMessages would have produced by chaining them one at a time.
//
// The result is trusted only once it is proven identical to what building
// it from items would have produced: translate.PromptHash recomputed over
// the concatenated messages must equal the head blob's own stored hash (the
// last entry WalkPrefixChain returns, since apply order puts the snapshot
// first and id's own row last). Anything short of that trust bar —
// WalkPrefixChain reporting no chain at all or one that never reached a
// snapshot within the walk bound, a blob that fails to decompress or
// unmarshal, or a hash that disagrees with a fresh render — is reported as
// errPrefixUnusable rather than as a failure: the prefix chain is only ever
// an optimisation over rebuilding from items, which remains authoritative,
// so a broken or incomplete cache entry degrades the request instead of
// failing it.
func (s *Server) rebuildFromPrefix(ctx context.Context, id string) (resolvedHistory, error) {
	st, err := s.store()
	if err != nil {
		return resolvedHistory{}, err
	}

	chain, err := st.WalkPrefixChain(ctx, id, s.deps.PrefixWalkDepth)
	if err != nil {
		if errors.Is(err, store.ErrPrefixIncomplete) || errors.Is(err, store.ErrNotFound) {
			return resolvedHistory{}, errPrefixUnusable
		}
		return resolvedHistory{}, fmt.Errorf("api: rebuild from prefix: walk prefix chain: %w", err)
	}

	var messages []translate.ChatMessage
	for _, blob := range chain {
		raw, err := store.DecompressBlob(nil, blob.Body)
		if err != nil {
			s.log.Warn("prefix blob failed to decompress, falling back to items",
				slog.String("response_id", blob.ResponseID), slog.Any("error", err))
			return resolvedHistory{}, errPrefixUnusable
		}
		part, err := translate.UnmarshalMessages(raw)
		if err != nil {
			s.log.Warn("prefix blob failed to unmarshal, falling back to items",
				slog.String("response_id", blob.ResponseID), slog.Any("error", err))
			return resolvedHistory{}, errPrefixUnusable
		}
		messages = append(messages, part...)
	}

	head := chain[len(chain)-1]
	if got := translate.PromptHash(messages); !bytes.Equal(got, head.PromptHash) {
		obs.PromptHashMismatchTotal.Inc()
		s.log.Warn("prefix hash mismatch against a fresh rebuild, falling back to items",
			slog.String("response_id", id))
		return resolvedHistory{}, errPrefixUnusable
	}

	return resolvedHistory{
		Messages:       messages,
		FromPrefix:     true,
		PrefixChainLen: len(chain),
	}, nil
}

// rebuildFromItems renders chain's own stored items into the message array
// resolveHistory falls back to whenever the prefix fast path is not usable.
// chain is head-first (index 0 is the response the caller asked about,
// depth ascending toward the root; see store.ChainEntry), the opposite of
// replay order, so this walks it back to front once it has grouped
// ListItemsForResponses' single-round-trip result by response id.
//
// ListItemsForResponses orders its rows by response_id lexicographically,
// which is not chain order at all — a lexicographically later response_id
// can be an earlier turn — but it DOES preserve origin/seq order within
// each response_id's own rows (see its own doc comment), which is exactly
// replay order for that one turn. Grouping by response id and then walking
// the group boundaries in chain order therefore restores full replay order
// without a second sort over the individual rows.
//
// The row count is checked against deps.MaxHistoryItems before any of it is
// decoded or rendered: a chain within depth but genuinely carrying more
// items than the configured ceiling is reported as errHistoryBoundExceeded
// rather than silently rendered short. A caller that received half a
// conversation with no error to explain why cannot tell that apart from a
// model that simply forgot the rest.
func (s *Server) rebuildFromItems(ctx context.Context, ownerID string, chain []store.ChainEntry) ([]translate.ChatMessage, int, error) {
	if len(chain) == 0 {
		return nil, 0, nil
	}

	st, err := s.store()
	if err != nil {
		return nil, 0, err
	}

	ids := make([]string, len(chain))
	for i, entry := range chain {
		ids[i] = entry.ID
	}

	rows, err := st.ListItemsForResponses(ctx, ownerID, ids)
	if err != nil {
		return nil, 0, fmt.Errorf("api: rebuild from items: list items: %w", err)
	}

	grouped := make(map[string][]store.Item, len(chain))
	for _, row := range rows {
		grouped[row.ResponseID] = append(grouped[row.ResponseID], row)
	}

	ordered := make([]store.Item, 0, len(rows))
	for i := len(chain) - 1; i >= 0; i-- {
		ordered = append(ordered, grouped[chain[i].ID]...)
	}

	if len(ordered) > s.deps.MaxHistoryItems {
		return nil, 0, fmt.Errorf("%w: history carries %d items, exceeds the configured max history items of %d",
			errHistoryBoundExceeded, len(ordered), s.deps.MaxHistoryItems)
	}

	history := make([]translate.HistoryItem, len(ordered))
	for i, it := range ordered {
		item, err := translate.FromStored(it.Type, it.Payload)
		if err != nil {
			return nil, 0, fmt.Errorf("api: rebuild from items: decode item %q: %w", it.ID, err)
		}
		history[i] = translate.HistoryItem{
			ResponseID: it.ResponseID,
			Origin:     int16(it.Origin),
			Seq:        it.Seq,
			Item:       item,
		}
	}

	messages := translate.RenderMessages(history, translate.RenderOptions{
		OnUnknownRole: obs.CountUnknownRole,
		OnUnknownItem: obs.CountUnknownItemType,
	})
	return messages, len(ordered), nil
}
