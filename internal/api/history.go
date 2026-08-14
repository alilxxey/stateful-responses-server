package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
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

	// Items is always len(Messages): the rendered message count that
	// reached (or would have reached) the outgoing prompt, on both rebuild
	// paths alike. It is never a raw stored-row count, even on the items
	// path, which does have one on hand - the prefix path has no row count
	// of its own left to report once everything is baked into a blob, and
	// reporting the two paths' own different countable things under the
	// one wire label history_depth{unit="items"} shares would make that
	// label mean two different units depending on which path happened to
	// serve a given request. It is never zero on a healthy fast path the
	// way a raw row count genuinely could be, which is the property that
	// actually matters for what this field feeds.
	Items int

	// FromPrefix reports which rebuild mode actually produced Messages,
	// mirroring obs.RebuildFromPrefix/RebuildFromItems without repeating
	// their string values here.
	FromPrefix bool

	// ReusedBytes is len(MarshalMessages(Messages)) when FromPrefix is
	// true, and 0 otherwise. An items rebuild reused nothing from a stored
	// prefix — it rebuilt the whole array from the authoritative source —
	// so reporting its full length here would make a caller's
	// obs.ObservePrefixReuse read close to 100% reuse on exactly the
	// requests where the prefix cache just failed, the reuse ratio and
	// the cache-miss rate moving in the same direction instead of
	// opposite ones.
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

// historyReplayable reports whether status is a turn's own outcome that a
// later turn may safely build history on, or a prefix blob may safely
// cache. translate.StatusCompleted and translate.StatusIncomplete both
// qualify: a token-budget or content-filter cutoff still delivered real
// content the client actually read, so the conversation must still be able
// to continue from it. Every other status - translate.StatusFailed above
// all, but also the ones a turn never actually reaches through this
// package's own two create paths today (queued, in_progress, cancelled) -
// does not: none of them denotes settled, client-visible content, so
// nothing downstream of this predicate may treat one as if it were part of
// the conversation. Both call sites that consult this - resolveHistory,
// refusing to build on such a parent at all, and finishTurn, refusing to
// write a prefix blob for one - exist because a single caller checking
// only one of the two leaves the other route to the same content still
// open.
func historyReplayable(status string) bool {
	switch status {
	case translate.StatusCompleted, translate.StatusIncomplete:
		return true
	default:
		return false
	}
}

// errStoreUnavailable is what every store-touching call in this file
// returns instead of dereferencing a nil store.Store. Deps.Store.Get() is
// nil both when persistence was never configured at all (store:false is
// the only path that deployment ever serves) and while a configured
// Postgres's first connection attempt, or a background reconnect after one
// failed, is still in flight: the two cases are indistinguishable from
// inside this package, but both deserve the same answer, "not available
// for this request," rather than a nil-interface method call's panic or
// silently treating a real, resolvable previous_response_id as if it could
// never exist. See failures.go's errServiceUnavailable for how this
// renders to a client.
var errStoreUnavailable = errors.New("api: persistence is not available for this request")

// errPreviousResponseNotReplayable marks a previous_response_id that
// resolves to a REAL row this owner really does own — WalkResponseChain's
// own owner-filtered anchor hop already returned store.ErrNotFound above if
// it did not — whose own outcome simply never reached a replayable terminal
// state (see historyReplayable). It is deliberately its own sentinel rather
// than another store.ErrNotFound: a caller that names this exact id has, by
// construction, already proven it owns the row (WalkResponseChain would
// have refused otherwise), so reusing the tenancy-hiding 404 store.ErrNotFound
// renders as here would not protect anything - there is nothing left to
// enumerate - it would only read as inconsistent with whatever GET already
// told the same caller about the same id a moment earlier. See
// errorFromStore (failures.go) for how this renders to a client.
var errPreviousResponseNotReplayable = errors.New("api: previous_response_id names a turn that did not reach a successful terminal state")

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
// itself names which bound and by how much. Both bounds are enforced on
// whichever rebuild mode actually runs — a bound is a fact about the
// conversation, not about which path happened to serve it, so a chain past
// either one must fail the same way whether its prefix cache is warm or
// cold; see rebuildFromPrefix's and rebuildFromItems' own doc comments. It
// is a fact about the REQUEST, not about this server: the conversation
// really is longer than this deployment is configured to continue, and no
// retry, with no other change, ever succeeds - see errorFromStore
// (failures.go) for why that is what decides its rendered status, not an
// opaque 500 that would tell a caller to retry a request no retry can fix.
var errHistoryBoundExceeded = errors.New("api: history exceeds a configured bound")

// errChainBroken marks a response chain whose own last resolved entry still
// names a parent (PreviousResponseID != nil) that WalkResponseChain's own
// recursive join could not resolve to a row at all, for a reason
// chainDepthExceeded's own bound cannot explain (see chainBroken's own doc
// comment for exactly which reason). Distinct from errHistoryBoundExceeded
// on purpose, even though both render as the same 400 status today for the
// same underlying reason (see errorFromStore): a bound-exceeded chain might
// genuinely have more history behind it that a larger bound would reach,
// while a broken one never will, no matter how the bound is tuned - the
// parent row itself is gone, most often because the caller deleted it
// (Postgres.DeleteResponse's own doc comment), which is exactly why this is
// the caller's own fact to be told, not this server's fault to apologise
// for with a 500 that promises a retry might help.
var errChainBroken = errors.New("api: response chain references a parent response that no longer exists")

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
// did not exist. Deps.Store's own type (*StoreHandle, not store.Store)
// backs this beyond convention: nothing else in this package can call a
// store method on it directly, since a *StoreHandle carries none of its
// own — the only way to reach one is Get(), which this is the only
// caller of.
func (s *Server) store() (store.Store, error) {
	st := s.deps.Store.Get()
	if st == nil {
		return nil, errStoreUnavailable
	}
	return st, nil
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
// never produce quietly. An empty chain never counts as exceeded regardless
// of maxDepth: len(chain) == maxDepth == 0 would otherwise fall through to
// indexing chain's last entry, which does not exist.
func chainDepthExceeded(chain []store.ChainEntry, maxDepth int) bool {
	if len(chain) == 0 || len(chain) != maxDepth {
		return false
	}
	return chain[len(chain)-1].PreviousResponseID != nil
}

// chainBroken reports whether chain stopped short of a legitimate root or a
// tenant boundary for a reason chainDepthExceeded's own bound cannot
// explain: chain's own last entry still names a parent
// (PreviousResponseID != nil) even though the walk had not yet reached
// maxDepth hops, so the bound is not why it stopped. Every response already
// records its own parent id as a plain column, independent of whether that
// parent's row still exists — previous_response_id carries no foreign key
// (see WalkResponseChain's own doc comment) — so this is not a guess about
// missing history, it is read directly off a column the walk already
// fetched: the row that id names is gone (its response was deleted, see
// Postgres.DeleteResponse's own doc comment for why that call now removes
// every row nothing else could still reach) or was never reachable under
// this owner at all (a forged or cross-tenant previous_response_id, refused
// the same way at every hop WalkResponseChain's own owner filter already
// documents). Silently accepting a chain like this as if it stopped at a
// true root — the only other shape available once the walk itself stops —
// would render a later turn's prompt on whatever fragment of the
// conversation survived, with nothing to tell a caller the rest is gone. An
// empty chain never counts as broken, the same defensive reason
// chainDepthExceeded's own doc comment gives: len(chain) == 0 has no last
// entry to index.
func chainBroken(chain []store.ChainEntry, maxDepth int) bool {
	if len(chain) == 0 || len(chain) >= maxDepth {
		return false
	}
	return chain[len(chain)-1].PreviousResponseID != nil
}

// chainResponseIDs collects chain's own response ids, the shape both
// CountItemsForResponses and ListItemsForResponses take their owner-scoped
// row set from.
func chainResponseIDs(chain []store.ChainEntry) []string {
	ids := make([]string, len(chain))
	for i, entry := range chain {
		ids[i] = entry.ID
	}
	return ids
}

// resolveHistory turns previousID into the message array a follow-up turn
// builds on. A nil previousID is a new conversation: there is no history to
// resolve, and this returns the zero resolvedHistory without touching the
// store at all.
//
// Otherwise it walks the owner-filtered response chain once, up front,
// regardless of which rebuild mode ends up serving the request.
// WalkResponseChain's own anchor hop already requires id and owner to match
// the same row GetResponse would have looked up, and returns
// store.ErrNotFound on zero rows exactly like GetResponse does, so a
// separate GetResponse call first would only spend a second owner-filtered
// round trip proving what this one walk already proves as a side effect of
// resolving it — a foreign or missing identifier becomes 404 before any
// prefix blob or item row is ever read, with one query instead of two. That
// chain is also what makes the prefix fast path safe to trust at all (see
// rebuildFromPrefix), and it is where the two configured bounds are
// enforced, once, ahead of either rebuild: MaxChainDepth via
// chainDepthExceeded, and MaxHistoryItems via a single CountItemsForResponses
// call whose result is compared against the exact same ceiling regardless
// of which rebuild mode is about to run. A conversation past either bound
// must fail the same way whether its prefix cache is warm or cold, not only
// when a cache miss happens to route it through items.
//
// From there this tries the prefix fast path (rebuildFromPrefix) and falls
// back to rebuilding from items (rebuildFromItems) whenever the fast path
// reports its own result is not usable. Both rebuild modes are timed as one
// obs.ObserveRebuild observation, by mode, and the resulting history size is
// recorded through obs.ObserveHistory once Messages is final.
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

	chain, err := st.WalkResponseChain(ctx, ownerID, *previousID, s.deps.MaxChainDepth)
	if err != nil {
		return resolvedHistory{}, fmt.Errorf("api: resolve history: walk response chain: %w", err)
	}
	// chain[0] is the head WalkResponseChain's own anchor hop resolved -
	// the exact response *previousID* names, never merely some ancestor of
	// it (WalkResponseChain already returned store.ErrNotFound above if
	// that hop did not exist or belonged to another owner). A client can
	// only ever have received real, replayable content from a turn whose
	// own outcome was successful; building this turn's prompt on one that
	// was not - failed, still in_progress, queued, or somehow cancelled -
	// would render generation the client never saw as if it had already
	// happened. This answers errPreviousResponseNotReplayable rather than
	// store.ErrNotFound: reaching this line already proves the row exists
	// and belongs to ownerID, so there is no tenant boundary left to hide -
	// see that sentinel's own doc comment for why collapsing it into the
	// same 404 as a missing or foreign id would only read as inconsistent
	// with what a GET on this exact id already told the same caller.
	if !historyReplayable(string(chain[0].Status)) {
		return resolvedHistory{}, fmt.Errorf("%w: previous_response_id %q has status %q", errPreviousResponseNotReplayable, *previousID, chain[0].Status)
	}
	if chainDepthExceeded(chain, s.deps.MaxChainDepth) {
		return resolvedHistory{}, fmt.Errorf("%w: response chain exceeds the configured max chain depth of %d",
			errHistoryBoundExceeded, s.deps.MaxChainDepth)
	}
	// chainBroken is the complementary case chainDepthExceeded cannot cover:
	// the chain stopped short of the bound because a hop it named could not
	// be resolved at all, not because there was nowhere further to look.
	// Checked before the item-count bound below for the same reason
	// chainDepthExceeded is: a chain that cannot be trusted to be complete
	// must never reach either rebuild mode, since both would silently build
	// a prompt on whatever fragment of it happened to still resolve.
	if chainBroken(chain, s.deps.MaxChainDepth) {
		return resolvedHistory{}, fmt.Errorf("%w: response %q names a previous_response_id that no longer resolves",
			errChainBroken, chain[len(chain)-1].ID)
	}

	itemCount, err := st.CountItemsForResponses(ctx, ownerID, chainResponseIDs(chain))
	if err != nil {
		return resolvedHistory{}, fmt.Errorf("api: resolve history: count items: %w", err)
	}
	if itemCount > int64(s.deps.MaxHistoryItems) {
		return resolvedHistory{}, fmt.Errorf("%w: history carries %d items, exceeds the configured max history items of %d",
			errHistoryBoundExceeded, itemCount, s.deps.MaxHistoryItems)
	}

	rebuildStart := time.Now()
	rh, err := s.rebuildFromPrefix(ctx, chain)
	mode := obs.RebuildFromPrefix
	if err != nil {
		if !errors.Is(err, errPrefixUnusable) {
			return resolvedHistory{}, err
		}
		mode = obs.RebuildFromItems

		messages, items, buildErr := s.rebuildFromItems(ctx, ownerID, chain)
		if buildErr != nil {
			return resolvedHistory{}, buildErr
		}
		rh = resolvedHistory{Messages: messages, Items: items}
	}
	obs.ObserveRebuild(mode, time.Since(rebuildStart))

	rh.ParentResponseID = previousID

	renderedBytes, err := translate.MarshalMessages(rh.Messages)
	if err != nil {
		return resolvedHistory{}, fmt.Errorf("api: resolve history: marshal messages: %w", err)
	}
	if rh.FromPrefix {
		// Only the prefix path's own bytes count as reused; see
		// resolvedHistory.ReusedBytes' own doc comment for why an items
		// rebuild leaves this at 0 instead. Items has no row count of its
		// own on this path either, so it takes the same rendered-message
		// count observability already treats as this path's stand-in. This
		// is a separate quantity from the MaxHistoryItems bound just
		// checked above: that bound is enforced on real stored rows,
		// specifically so it cannot be satisfied differently depending on
		// how many rows a render happens to collapse into one message.
		rh.ReusedBytes = len(renderedBytes)
		rh.Items = len(rh.Messages)
	}

	obs.ObserveHistory(rh.Items, approxTokens(len(renderedBytes)))

	return rh, nil
}

// rebuildFromPrefix replays chain[0]'s own materialised prefix chain: the
// nearest snapshot plus every delta on top of it, in the apply order
// WalkPrefixChain already returns them in (chain is head-first, so
// chain[0] is the response resolveHistory asked about; see
// store.ChainEntry). Each blob decompresses and unmarshals independently
// and the results concatenate directly — a snapshot blob holds a whole
// rendered array, a delta blob holds only the suffix appended on top of
// its parent (see store.PrefixBlob), so concatenating them in apply order
// reconstructs the same array AppendMessages would have produced by
// chaining them one at a time.
//
// chain is the SAME owner-filtered response chain resolveHistory already
// walked, and passing it in (rather than just chain[0]'s own id) is what
// makes this path safe to trust at all. prefix_blobs carries no owner_id
// column, and WalkPrefixChain follows parent_id — a column independent of
// previous_response_id, with no foreign key of its own — unconditionally:
// nothing at the schema level stops a blob chain from stepping onto a
// response that belongs to a different owner, the way WalkResponseChain's
// own recursive term is specifically built to refuse (see its doc
// comment). Every blob WalkPrefixChain returns is checked against chain's
// own set of ids before any of it is trusted; the first one that is not a
// member is treated exactly like a broken cache entry (errPrefixUnusable)
// and this falls back to items, which is safe by construction — it only
// ever reads rows ListItemsForResponses filters to this owner and to the
// ids chain itself already proved belong to it.
//
// deps.MaxHistoryItems is not checked here: resolveHistory already checked
// the real stored row count, via CountItemsForResponses, before either
// rebuild mode ran, specifically so the bound is the same ceiling on the
// same quantity regardless of which mode ends up serving the request — a
// decompressed blob has no rows of its own left to count, and the rendered
// message count it does have is routinely smaller than the row count that
// produced it (several rows collapse into one message on assembly), so
// checking a message count here instead would let this path answer a
// conversation the items path would refuse for being too large.
//
// The result is trusted only once translate.PromptHash recomputed over the
// concatenated messages equals the head blob's own stored hash (the last
// entry WalkPrefixChain returns, since apply order puts the snapshot first
// and chain[0]'s own row last). Short of that: WalkPrefixChain reporting no
// chain at all or one that never reached a snapshot within the walk bound,
// a blob that fails to decompress or unmarshal, or a hash that disagrees
// with a fresh render are all reported as errPrefixUnusable — the prefix
// chain is only ever an optimisation over rebuilding from items, which
// remains authoritative, so a broken, untrustworthy or incomplete cache
// entry degrades the request instead of failing it.
func (s *Server) rebuildFromPrefix(ctx context.Context, chain []store.ChainEntry) (resolvedHistory, error) {
	if len(chain) == 0 {
		return resolvedHistory{}, errPrefixUnusable
	}

	st, err := s.store()
	if err != nil {
		return resolvedHistory{}, err
	}

	id := chain[0].ID
	blobs, err := st.WalkPrefixChain(ctx, id, s.deps.PrefixWalkDepth)
	if err != nil {
		if errors.Is(err, store.ErrPrefixIncomplete) || errors.Is(err, store.ErrNotFound) {
			return resolvedHistory{}, errPrefixUnusable
		}
		return resolvedHistory{}, fmt.Errorf("api: rebuild from prefix: walk prefix chain: %w", err)
	}

	allowed := make(map[string]struct{}, len(chain))
	for _, entry := range chain {
		allowed[entry.ID] = struct{}{}
	}
	for _, blob := range blobs {
		if _, ok := allowed[blob.ResponseID]; !ok {
			s.log.Warn("prefix chain referenced a response outside the owner-filtered chain, falling back to items",
				slog.String("response_id", blob.ResponseID))
			return resolvedHistory{}, errPrefixUnusable
		}
	}

	var messages []translate.ChatMessage
	for _, blob := range blobs {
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

	if len(messages) > s.deps.MaxHistoryItems {
		return resolvedHistory{}, fmt.Errorf("%w: history carries %d messages, exceeds the configured max history items of %d",
			errHistoryBoundExceeded, len(messages), s.deps.MaxHistoryItems)
	}

	head := blobs[len(blobs)-1]
	if got := translate.PromptHash(messages); !bytes.Equal(got, head.PromptHash) {
		obs.PromptHashMismatchTotal.Inc()
		s.log.Warn("prefix chain hash disagrees with its own head blob, falling back to items",
			slog.String("response_id", id))
		return resolvedHistory{}, errPrefixUnusable
	}

	return resolvedHistory{
		Messages:       messages,
		FromPrefix:     true,
		PrefixChainLen: len(blobs),
	}, nil
}

// rebuildFromItems renders chain's own stored items into the message array
// resolveHistory falls back to whenever the prefix fast path is not usable.
// chain is head-first (index 0 is the response the caller asked about,
// depth ascending toward the root; see store.ChainEntry), the opposite of
// replay order, so this walks it back to front once it has grouped
// ListItemsForResponses' single-round-trip result by response id.
//
// ListItemsForResponses orders its rows by (response_id, origin, seq),
// which sorts responses lexicographically rather than in chain order at
// all — a lexicographically later response_id can be an earlier turn — and,
// within one response_id, only as far as origin then seq: store.go's own
// InputItemPage doc comment states plainly that (response_id, origin, seq)
// is not unique, so wherever two of one response's own items share both,
// the database's own order between them is whatever the scan happened to
// produce that time, not a promise. Grouping by response id restores
// inter-turn order; each group is then sorted explicitly by
// (origin, seq, id), the id breaking exactly the tie neither the query nor
// that key guarantees can never happen, so the rebuilt array is
// deterministic regardless of what the underlying scan returned.
//
// Instructions comes from chain's own root (the last entry, chain being
// head-first), a column on the response row itself, rather than being
// re-derived from anything. It is the one field this rebuild could not
// recover at all without it: Instructions is a per-request field
// AppendMessages renders as a leading message on a conversation's very
// first turn only and never stores as an item (see AppendMessages' own doc
// comment on that rule), so a from-items replay with no other way to reach
// it would silently render every conversation without its own system
// prompt — not a slower render, a different one — the moment the prefix
// cache ever missed once. And because the blob written for whatever turn
// gets rendered this way becomes the next turn's own starting point, that
// loss would not self-heal: one transient cache miss would permanently
// strip the instructions from the rest of the conversation.
//
// deps.MaxHistoryItems is not checked here: resolveHistory already checked
// the real stored row count, via CountItemsForResponses, before either
// rebuild mode ran (see resolveHistory's own doc comment for why that
// check needed to move ahead of both rebuilds rather than live inside each
// one). ListItemsForResponses below is therefore not bounded on its own
// side either; the count check that ran first is what keeps it from ever
// fetching an unbounded number of rows.
func (s *Server) rebuildFromItems(ctx context.Context, ownerID string, chain []store.ChainEntry) ([]translate.ChatMessage, int, error) {
	if len(chain) == 0 {
		return nil, 0, nil
	}

	st, err := s.store()
	if err != nil {
		return nil, 0, err
	}

	rows, err := st.ListItemsForResponses(ctx, ownerID, chainResponseIDs(chain))
	if err != nil {
		return nil, 0, fmt.Errorf("api: rebuild from items: list items: %w", err)
	}

	grouped := make(map[string][]store.Item, len(chain))
	for _, row := range rows {
		grouped[row.ResponseID] = append(grouped[row.ResponseID], row)
	}
	for _, group := range grouped {
		sortItemGroup(group)
	}

	ordered := make([]store.Item, 0, len(rows))
	for i := len(chain) - 1; i >= 0; i-- {
		ordered = append(ordered, grouped[chain[i].ID]...)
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
		Instructions:  chain[len(chain)-1].Instructions,
		OnUnknownRole: obs.CountUnknownRole,
		// OnUnknownItem is deliberately left unwired here, unlike
		// OnUnknownRole and OnUnknownCallID beside it: every item this
		// walk can find was already written to storage once, which means
		// it already passed through decodeCreate's own ParseInput at the
		// turn that first introduced it - the one place UnknownItemTypeTotal
		// counts a genuine arrival (see persist.go's openTurn, which wires
		// the same callback the same way for the identical reason). A cold
		// rebuild replays old, already-counted items; it introduces no new
		// arrival for this metric to report, however many times a prefix
		// cache miss makes it run.
		OnUnknownCallID: obs.CountUnknownCallID,
	})
	// items is always len(messages), not the raw row count ordered holds:
	// see resolvedHistory.Items' own doc comment for why the prefix path
	// has no row count of its own to report, and why this path reports the
	// same rendered-message unit instead of the two disagreeing under one
	// wire label.
	return messages, len(messages), nil
}

// sortItemGroup orders one response's own rows deterministically by
// (origin, seq, id). The first two already arrive sorted from
// ListItemsForResponses' own ORDER BY; this only breaks the tie neither
// that query nor (response_id, origin, seq) as a key guarantees cannot
// happen (see store.go's own InputItemPage doc comment). Stable, so two
// rows the query already fully ordered are never reshuffled by this pass.
func sortItemGroup(group []store.Item) {
	sort.SliceStable(group, func(i, j int) bool {
		a, b := group[i], group[j]
		if a.Origin != b.Origin {
			return a.Origin < b.Origin
		}
		if a.Seq != b.Seq {
			return a.Seq < b.Seq
		}
		return a.ID < b.ID
	})
}
