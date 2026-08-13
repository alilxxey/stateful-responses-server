package api

import (
	"encoding/json"
	"net/http"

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

func writeNotImplemented(w http.ResponseWriter, feature string) {
	WriteError(w, http.StatusNotImplemented,
		feature+" is not implemented by this build",
		ErrorTypeServer, CodeServerError)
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
// server_error} with writeInternal rather than carrying a code of its own:
// the closed vocabulary above (CodeInvalidRequest, CodeInvalidAPIKey,
// CodeNotFound, CodeRateLimitExceeded, CodeServerError) has no member that
// fits a pod refusing work because it is about to exit - rate_limit_exceeded
// already names a distinct, real condition (writeTooManyStreams, a caller
// that could get in if it waited for a slot rather than a pod that will
// never open one) and reusing it here would make the two indistinguishable
// to a client that does treat them differently. Inventing a new code
// instead would make a strict client that switches on this closed enum fail
// to classify the response at all - worse than answering with the nearest
// existing member. The distinction a client that does care can still make
// lives one level up, in what the closed enum does not have to carry twice:
// the 503 status itself, which HTTP already defines as temporary and
// retryable where a bare 500 is not, plus Retry-After naming how long.
func writeShuttingDown(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "5")
	WriteError(w, http.StatusServiceUnavailable,
		"The server is shutting down and is not accepting new requests.",
		ErrorTypeServer, CodeServerError)
}
