package api

import (
	"encoding/json"
	"net/http"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
)

// Error types accepted by OpenAI clients. Anything outside this set makes SDKs
// fall through to a generic parse path and lose the message.
const (
	ErrorTypeInvalidRequest = "invalid_request_error"
	ErrorTypeAuthentication = "authentication_error"
	ErrorTypePermission     = "permission_error"
	ErrorTypeNotFound       = "not_found_error"
	ErrorTypeRateLimit      = "rate_limit_error"
	ErrorTypeServer         = "server_error"
)

// Error codes live in internal/translate, next to the rest of the Responses
// wire vocabulary (Status, FinishReason, IncompleteReason); referencing them
// here rather than redeclaring keeps one definition of the closed enum
// instead of two kept in step by convention. Strict clients switch on this
// field against that closed enum, so inventing a code makes them fail to
// classify the error at all.
const (
	CodeInvalidRequest    = translate.CodeInvalidRequest
	CodeInvalidAPIKey     = translate.CodeInvalidAPIKey
	CodeNotFound          = translate.CodeNotFound
	CodeRateLimitExceeded = translate.CodeRateLimitExceeded
	CodeServerError       = translate.CodeServerError
)

// ErrorBody is the OpenAI error object. param and code are serialised as null
// rather than omitted: clients dereference both unconditionally.
type ErrorBody struct {
	Message string  `json:"message"`
	Type    string  `json:"type"`
	Param   *string `json:"param"`
	Code    *string `json:"code"`
}

// ErrorEnvelope is the top-level error response shape.
type ErrorEnvelope struct {
	Error ErrorBody `json:"error"`
}

func newError(message, errType, code string, param *string) ErrorEnvelope {
	body := ErrorBody{Message: message, Type: errType, Param: param}
	if code != "" {
		body.Code = &code
	}
	return ErrorEnvelope{Error: body}
}

func writeError(w http.ResponseWriter, status int, env ErrorEnvelope) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(env)
}

// WriteError renders an OpenAI-shaped error response.
func WriteError(w http.ResponseWriter, status int, message, errType, code string) {
	writeError(w, status, newError(message, errType, code, nil))
}

// WriteParamError renders an OpenAI-shaped error naming the offending field.
func WriteParamError(w http.ResponseWriter, status int, message, errType, code, param string) {
	writeError(w, status, newError(message, errType, code, &param))
}

// writeNotImplemented answers a route this build recognises but does not
// yet act on. 400, not 501: the official SDKs' own retry predicate retries
// any >=500 status without distinguishing "Not Implemented" from a genuine
// server fault, so a client probing one of these routes burns its whole
// retry budget on a request no retry could ever fix. invalid_request_error
// is the honest classification either way - the caller asked this server to
// do something it is not wired to do, not something this server itself got
// wrong - and a 400 also keeps this answer distinguishable from errNotFound's
// 404, which means a genuinely unknown URL rather than a known one this
// build has not implemented yet.
func writeNotImplemented(w http.ResponseWriter, feature string) {
	WriteError(w, http.StatusBadRequest,
		feature+" is not implemented by this build",
		ErrorTypeInvalidRequest, CodeInvalidRequest)
}

func writeNotFound(w http.ResponseWriter) {
	// An object owned by somebody else answers exactly like one that does not
	// exist, so probing cannot enumerate other tenants.
	WriteError(w, http.StatusNotFound, "Unknown request URL or object.", ErrorTypeNotFound, CodeNotFound)
}

func writeMethodNotAllowed(w http.ResponseWriter) {
	WriteError(w, http.StatusMethodNotAllowed, "Method not allowed for this URL.", ErrorTypeInvalidRequest, CodeInvalidRequest)
}

func writeInternal(w http.ResponseWriter) {
	// Deliberately opaque: the request id in the response header is the only
	// handle a caller gets, the detail stays in the log.
	WriteError(w, http.StatusInternalServerError,
		"The server had an error while processing your request.",
		ErrorTypeServer, CodeServerError)
}

func writeTooManyStreams(w http.ResponseWriter, retryAfter string) {
	w.Header().Set("Retry-After", retryAfter)
	WriteError(w, http.StatusTooManyRequests,
		"Too many concurrent streams on this server. Retry shortly.",
		ErrorTypeRateLimit, CodeRateLimitExceeded)
}

// writeShuttingDown deliberately shares {type: server_error, code:
// server_error} with errServiceUnavailable's own degraded-start 503 rather
// than carrying a code of its own: the closed vocabulary above
// (CodeInvalidRequest, CodeInvalidAPIKey, CodeNotFound, CodeRateLimitExceeded,
// CodeServerError) still has no member that fits a pod refusing work
// because it is about to exit - rate_limit_exceeded already names a
// distinct, real condition (writeTooManyStreams, a caller that could get in
// if it waited for a slot rather than a pod that will never open one) and
// reusing it here would make the two indistinguishable to a client that
// does treat them differently, and inventing a new member would make a
// strict client that switches on this closed enum fail to classify the
// response at all - worse than answering with the nearest existing member.
//
// What used to also match errServiceUnavailable's shape was its own literal
// wording - "shutting down and is not accepting new requests" - and that,
// unlike the shared code, was a genuine problem: shutdownGate runs ahead of
// ownerFor on purpose (see that function's own doc comment), so any
// unauthenticated caller could read this pod's lifecycle state straight off
// the wire, a free readiness oracle on a port whose own stated policy is
// that nothing revealing internals is reachable pre-auth. The message below
// is opaque instead, matching writeInternal's own "deliberately opaque"
// precedent, and Connection: close is set - the correct instruction to any
// client or proxy either way, since this connection will not be reused, but
// specifically NOT set on the degraded-start 503, which is why it is a weak
// but genuine, machine-readable half of the distinction an operator's own
// dashboard cannot get from the body alone. The strong half is
// ShutdownRefusalsTotal, which only this function increments.
func writeShuttingDown(w http.ResponseWriter) {
	obs.ShutdownRefusalsTotal.Inc()
	w.Header().Set("Connection", "close")
	w.Header().Set("Retry-After", "5")
	WriteError(w, http.StatusServiceUnavailable,
		"The server is not able to process this request right now. Retry shortly.",
		ErrorTypeServer, CodeServerError)
}
