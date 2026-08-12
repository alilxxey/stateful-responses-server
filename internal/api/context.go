package api

import "context"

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
// StoreSet exists because Store's own zero value, false, is a legitimate
// answer a handler can give on purpose, and is indistinguishable from
// "never asked" without a second field. Streaming carries no such flag:
// its zero value, false, is already the right default for a request whose
// handler has not determined otherwise, so there is no third state for it
// to express.
//
// A requestState is created once per request, attached to that request's
// context, and mutated in place by whichever handler goroutine owns it.
// The metrics middleware reads it back in a deferred func that runs after
// next.ServeHTTP returns. That return is the synchronization: Go's memory
// model guarantees a function's writes are visible to its own caller once
// it returns, with no lock or atomic required, as long as only that one
// goroutine ever touches the state. A handler that hands the state, or a
// context carrying it, to a goroutine it does not wait on before returning
// puts a write on the wrong side of that edge, and the read may or may not
// see it.
type requestState struct {
	OwnerID string
	Bearer  string

	Store     bool
	StoreSet  bool
	Streaming bool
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

// markOwner records the caller identity an authenticator resolved for this
// request. It is a no-op when ctx carries no requestState, so a handler
// exercised outside the full middleware stack can call it unconditionally
// instead of guarding every call site on whether the state exists.
func markOwner(ctx context.Context, ownerID, bearer string) {
	if st := requestStateFrom(ctx); st != nil {
		st.OwnerID = ownerID
		st.Bearer = bearer
	}
}

// markStore records whether this turn is stateful, once the handler has
// parsed the request body far enough to know. See requestState's own doc
// comment for why this also sets StoreSet rather than leaving the true/false
// answer to be inferred from Store alone.
func markStore(ctx context.Context, store bool) {
	if st := requestStateFrom(ctx); st != nil {
		st.Store = store
		st.StoreSet = true
	}
}

// markStreaming records whether the handler is serving this request as an
// SSE stream, once it has parsed enough of the request to know.
func markStreaming(ctx context.Context, streaming bool) {
	if st := requestStateFrom(ctx); st != nil {
		st.Streaming = streaming
	}
}
