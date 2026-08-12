package api

import (
	"context"
	"sync"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// requestState carries facts a handler only learns while it runs, for the
// metrics middleware to read back out once the handler has already
// returned. store and stream both live in the POST body, and the body
// belongs to the handler alone: a middleware that read it first to learn
// these two fields would leave nothing on the wire for the handler's own
// json.Decoder to consume. Reading them off the query string instead, the
// only other thing available before the handler runs, could not work
// either, for the opposite reason: real callers put store and stream in
// the body, not the query, so reading the query string left the store
// label permanently "unset" and the streaming label permanently false on
// every request that mattered. requestState is the third option: the
// handler records what it learns as it learns it, and the middleware reads
// that record back after the handler returns, so the label describes what
// actually happened rather than what the middleware assumed on the way in.
//
// StoreSet and StreamingSet exist because Store's and Streaming's own zero
// value, false, is a legitimate answer a handler can give on purpose, and
// is indistinguishable from "never asked" without a second field: a
// request that fails before the handler reaches the marker call that would
// have supplied the real answer — an authentication error, a validation
// failure ahead of the body field that names it — must report that it
// never decided, not a guessed false.
//
// A requestState is created once per request and attached to that
// request's context, but nothing about the context it travels on limits it
// to one goroutine. A handler is free to spawn work it does not wait for
// before returning, on a context derived from the request's own —
// context.WithoutCancel, for instance, detaches cancellation but not value
// lookups, so the exact same *requestState stays reachable through it. mu
// is what makes that safe rather than merely undocumented: every field
// read and every field write goes through it. seal is the other half —
// accessLog's deferred func calls it, once, as the first thing it does,
// before reading any field for this request's own metric labels. A marker
// call that acquires the lock afterward, from any goroutine, finds sealed
// already true and is refused: the value it carried is not applied, and
// LateRequestStateWriteTotal counts it by field instead, so a caller that
// reaches a requestState after its request has already been accounted for
// finds out from a metric on its very first request rather than losing the
// value in silence.
type requestState struct {
	mu     sync.Mutex
	sealed bool

	OwnerID string
	Bearer  string

	Store        bool
	StoreSet     bool
	Streaming    bool
	StreamingSet bool
}

type requestStateKey struct{}

// withRequestState attaches st to ctx for a later requestStateFrom to find.
func withRequestState(ctx context.Context, st *requestState) context.Context {
	return context.WithValue(ctx, requestStateKey{}, st)
}

// requestStateFrom returns the requestState attached to ctx, or nil if none
// was ever attached: a context built outside the middleware chain that
// calls withRequestState, for instance in a test that drives a handler
// directly.
func requestStateFrom(ctx context.Context) *requestState {
	st, _ := ctx.Value(requestStateKey{}).(*requestState)
	return st
}

// seal freezes st against further writes. See requestState's own doc
// comment for why this exists and what happens to a marker call that
// reaches st afterward.
func (st *requestState) seal() {
	st.mu.Lock()
	st.sealed = true
	st.mu.Unlock()
}

// storeSnapshot returns Store and StoreSet under lock, for a reader that
// must not itself hold requestState's mutex across unrelated work, such as
// a metric WithLabelValues call or a query-string fallback.
func (st *requestState) storeSnapshot() (store, ok bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.Store, st.StoreSet
}

// streamingSnapshot is storeSnapshot's Streaming/StreamingSet counterpart.
func (st *requestState) streamingSnapshot() (streaming, ok bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.Streaming, st.StreamingSet
}

// ownerSnapshot returns OwnerID and Bearer under lock.
func (st *requestState) ownerSnapshot() (ownerID, bearer string) {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.OwnerID, st.Bearer
}

// markOwner records the caller identity an authenticator resolved for this
// request. It is a no-op when ctx carries no requestState, so a handler
// exercised outside the full middleware stack can call it unconditionally
// instead of guarding every call site on whether the state exists. See
// requestState's own doc comment for what happens when this arrives after
// sealing.
func markOwner(ctx context.Context, ownerID, bearer string) {
	st := requestStateFrom(ctx)
	if st == nil {
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.sealed {
		obs.LateRequestStateWriteTotal.WithLabelValues(obs.RequestStateFieldOwner).Inc()
		return
	}
	st.OwnerID = ownerID
	st.Bearer = bearer
}

// markStore records whether this turn is stateful, once the handler has
// parsed the request body far enough to know. See requestState's own doc
// comment for why this also sets StoreSet, and for what happens when this
// arrives after sealing.
func markStore(ctx context.Context, store bool) {
	st := requestStateFrom(ctx)
	if st == nil {
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.sealed {
		obs.LateRequestStateWriteTotal.WithLabelValues(obs.RequestStateFieldStore).Inc()
		return
	}
	st.Store = store
	st.StoreSet = true
}

// markStreaming records whether the handler is serving this request as an
// SSE stream, once it has parsed enough of the request to know. See
// requestState's own doc comment for why this also sets StreamingSet, and
// for what happens when this arrives after sealing.
func markStreaming(ctx context.Context, streaming bool) {
	st := requestStateFrom(ctx)
	if st == nil {
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.sealed {
		obs.LateRequestStateWriteTotal.WithLabelValues(obs.RequestStateFieldStreaming).Inc()
		return
	}
	st.Streaming = streaming
	st.StreamingSet = true
}
