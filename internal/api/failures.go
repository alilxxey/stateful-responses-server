package api

import (
	"errors"
	"net/http"

	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
	"github.com/stateful-responses/stateful-responses-server/internal/upstream"
)

// apiError is a failure a handler has already classified but not yet
// rendered. Handlers return *apiError through several layers of function
// calls (decodeCreate, ownerFor, history resolution, ...) so a single write
// call at the top decides how the response actually looks, rather than
// every intermediate layer needing its own http.ResponseWriter and its own
// opinion about status codes.
type apiError struct {
	status  int
	message string
	errType string
	code    string
	// param names the offending field for a validation error. Left empty
	// for a failure with no single field to blame, which write renders as
	// a null param rather than an empty string one: see write's own
	// comment for why that distinction matters to a client.
	param string
	// retryAfter sets the Retry-After header, in seconds, when non-empty.
	// Reserved for a failure the client did nothing wrong to cause and
	// should simply retry, as opposed to every other apiError here, which
	// names something the caller (or this server, opaquely) got wrong.
	retryAfter string
}

// write renders e onto w as the OpenAI-shaped error envelope errors.go
// defines. A non-empty param routes through WriteParamError; every apiError
// built with an empty one (a body too large, an opaque store or upstream
// failure) instead goes through WriteError, so the wire result is a null
// param rather than an empty string one. ErrorBody's own field is
// dereferenced unconditionally by real clients, so the two must stay
// distinguishable: null means "no field to name", not "the field is named
// the empty string".
func (e *apiError) write(w http.ResponseWriter) {
	if e.retryAfter != "" {
		w.Header().Set("Retry-After", e.retryAfter)
	}
	if e.param != "" {
		WriteParamError(w, e.status, e.message, e.errType, e.code, e.param)
		return
	}
	WriteError(w, e.status, e.message, e.errType, e.code)
}

// errNotFound is the one 404 shape this API ever returns, for a resource
// that is missing or belongs to somebody else: see internal/store's own
// tenancy doc comment for why those two cases must answer identically.
func errNotFound() *apiError {
	return &apiError{
		status:  http.StatusNotFound,
		message: "Unknown request URL or object.",
		errType: ErrorTypeNotFound,
		code:    CodeNotFound,
	}
}

// errBadRequest builds a 400 naming param, or naming nothing when param is
// empty: see write's own comment for what that empty string becomes on the
// wire. code is left unset on purpose, which renders as null the same way
// param does when empty: the real API leaves code null on a 400 with no
// more specific classification, and CodeInvalidRequest is textually
// identical to ErrorTypeInvalidRequest, so setting it here would only ever
// repeat what type already said. A validation failure this build names for
// itself - a parameter this milestone does not implement, say - still gets
// no code of its own for the same reason errors.go's closed enum exists at
// all: inventing one here would start a second, build-specific vocabulary
// next to the real one. Callers with an actual OpenAI code to report (the
// 401 path's invalid_api_key, for instance) go through their own
// constructor instead of this one.
func errBadRequest(message, param string) *apiError {
	return &apiError{
		status:  http.StatusBadRequest,
		message: message,
		errType: ErrorTypeInvalidRequest,
		param:   param,
	}
}

// errUnauthorized builds the 401 an unresolved credential produces.
func errUnauthorized(message string) *apiError {
	return &apiError{
		status:  http.StatusUnauthorized,
		message: message,
		errType: ErrorTypeAuthentication,
		code:    CodeInvalidAPIKey,
	}
}

// errInternal is the one 500 shape this API returns. Its message stays as
// opaque as writeInternal's own, on purpose: the two must read identically
// to a client, since neither may reveal which internal call actually
// failed.
func errInternal() *apiError {
	return &apiError{
		status:  http.StatusInternalServerError,
		message: "The server had an error while processing your request.",
		errType: ErrorTypeServer,
		code:    CodeServerError,
	}
}

// errServiceUnavailable builds the 503 a degraded start produces: no
// database has published a working handle yet, whether because none was
// ever configured to arrive, or because it has not finished connecting.
// Unlike errInternal, this names something the client did nothing wrong to
// cause and can fix by nothing more than waiting: retryAfter matches
// postgresRetryInterval, the cadence cmd/server's own background reconnect
// loop polls at, so a client that honours the header retries no sooner
// than the next attempt could plausibly have succeeded.
func errServiceUnavailable() *apiError {
	return &apiError{
		status:     http.StatusServiceUnavailable,
		message:    "The server is temporarily unable to process this request. Retry shortly.",
		errType:    ErrorTypeServer,
		code:       CodeServerError,
		retryAfter: "5",
	}
}

// errorFromStore renders a store failure for a client. store.ErrNotFound,
// errDuplicateInputItemID, errStoreUnavailable, errPreviousResponseNotReplayable,
// errChainBroken and errHistoryBoundExceeded (all history.go) are the only
// cases with a more specific answer than 500, because they are the only
// ones this layer's own contract distinguishes from an opaque failure. 500
// is a promise this layer only makes when both halves of it are true: the
// failure is this server's own, and retrying may work. None of the other
// sentinels satisfies that promise - each names a fact about the CALLER's
// own request (a parent that never finished, a chain with a gap in it, a
// conversation past a configured bound, two input items claiming the same
// id), not this server's own trouble, and no amount of retrying changes any
// of them, so each renders as a 400 a caller can act on instead.
//
// store.ErrConflict is deliberately NOT one of these: AppendItems' own
// in-batch duplicate-id guard (validateItemBatchIDs) is a store-layer
// invariant against any batch that assigns one row id to two rows, but
// every row's own id is minted independently of the item it carries
// (rowID, persist.go) before AppendItems ever sees it, so nothing this
// layer sends it can trip that guard - a real ErrConflict here could only
// mean this server's own id-minting collided with itself, never that the
// caller's request was malformed, and rendering it as a client-facing 400
// would blame the caller for a fault entirely on this side. It falls
// through to the same opaque 500 any other unclassified failure gets.
// errDuplicateInputItemID is the caller-facing guard for the same class of
// request C5/C13 named (internal/api/persist.go's duplicateDisplayedItemID):
// it reads the client's own req.InputItems directly, before a row id is
// ever minted, so it is never reachable from anything but a genuinely
// malformed request.
//
// The five never overlap in practice - a request either never reached a
// database at all, reached one that answered "not found", carried two
// input items with one displayed id, or named a real, owned parent with a
// problem of its own - but errStoreUnavailable is checked first
// regardless, so which branch wins is a stated rule rather than an
// accident of errors.Is's own unwrap order.
func errorFromStore(err error) *apiError {
	if errors.Is(err, errStoreUnavailable) {
		return errServiceUnavailable()
	}
	if errors.Is(err, errPreviousResponseNotReplayable) {
		return errBadRequest("'previous_response_id' refers to a turn that did not complete successfully and cannot be continued.", "previous_response_id")
	}
	if errors.Is(err, errChainBroken) {
		return errBadRequest("'previous_response_id' refers to a chain that is missing an earlier response and cannot be continued.", "previous_response_id")
	}
	if errors.Is(err, errHistoryBoundExceeded) {
		return errBadRequest("'previous_response_id' refers to a conversation that is too long to continue.", "previous_response_id")
	}
	if errors.Is(err, store.ErrNotFound) {
		return errNotFound()
	}
	if errors.Is(err, errDuplicateInputItemID) {
		return errBadRequest("'input' contains two items with the same id.", "input")
	}
	return errInternal()
}

// errorFromUpstream renders a failed create call: a failed upstream call
// itself, or this service's own failure to turn a well-formed reply into
// events. Code and Type already live on the closed enum classification
// performs (see upstream.Error's own doc comment), so this only relays them
// onto the same wire vocabulary; nothing here invents a code of its own.
// StatusCode 0 marks a call that never produced an HTTP response at all
// (upstream.ClassifyTransport, for a dial failure, a canceled or expired
// context, or a stream that broke mid-read), which this layer answers with
// 502: the server did reach out on the caller's behalf and got nothing
// usable back, and that is a gateway failure, not the caller's request being
// malformed. An err that is not an *upstream.Error at all falls back to the
// same opaque 500 errInternal reports for any other unclassified failure -
// reachable, not merely defensive: create_sync.go's own failCreate passes
// TranslateCompletion's internal failure (an accumulator invariant
// violation on an otherwise well-formed reply) through this same call, which
// is genuinely never an *upstream.Error, so this fallback is what a caller
// there relies on rather than a possibility it merely guards against.
func errorFromUpstream(err error) *apiError {
	var uerr *upstream.Error
	if !errors.As(err, &uerr) {
		return errInternal()
	}
	status := uerr.StatusCode
	if status == 0 {
		status = http.StatusBadGateway
	}
	return &apiError{status: status, message: uerr.Message, errType: uerr.Type, code: uerr.Code}
}

// listEnvelope is the Responses API's paginated list wrapper. Every field
// carries no omitempty: a client reads first_id, last_id and has_more
// straight off the object on an empty page exactly as it does on a full
// one, so the shape must not change between the two.
type listEnvelope struct {
	Data    []translate.Item `json:"data"`
	FirstID *string          `json:"first_id"`
	LastID  *string          `json:"last_id"`
	HasMore bool             `json:"has_more"`
	Object  string           `json:"object"`
}

// newListEnvelope wraps items into the shape every list endpoint in this
// API returns. A nil items becomes an empty array rather than null, mirroring
// translate.Response's own MarshalJSON discipline for the same reason: a
// client iterates data directly, with no nil check. first_id and last_id
// stay null on an empty page rather than being omitted, since a client that
// dereferences them unconditionally needs the key present either way.
//
// rowIDs is the storage row's own id for each entry in items, one per item
// and in the same order - the value the caller's own cursor (after) already
// resolves against, via store.GetItem - never items[i].ID(), the item
// PAYLOAD's own id. The two coincide for an ordinary modelled item, but not
// always: Item.ID() is a documented no-op that reports "" for any item type
// this build does not model, so a page boundary on an unmodelled item would
// publish an empty-string cursor that can never resolve back to a row (the
// official SDK's own auto-pagination just stops there, silently truncating
// the caller's view); and an item_reference's own ID() names the item it
// points AT, not this row, so it is never a safe stand-in for this row's own
// cursor either. Building first_id/last_id from the row id side-steps both:
// it is what a client's after actually gets resolved against, so it is what
// must be published as the value that resolves it again.
func newListEnvelope(items []translate.Item, rowIDs []string, hasMore bool) any {
	data := items
	if data == nil {
		data = []translate.Item{}
	}
	env := listEnvelope{Data: data, HasMore: hasMore, Object: "list"}
	if len(rowIDs) > 0 {
		first := rowIDs[0]
		last := rowIDs[len(rowIDs)-1]
		env.FirstID = &first
		env.LastID = &last
	}
	return env
}
