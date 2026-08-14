package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/stateful-responses/stateful-responses-server/internal/auth"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
)

// createRequest is a POST /v1/responses body once it has been read,
// size-checked, decoded and validated for shape. Everything past that —
// whether the model exists, whether history resolves — is not this layer's
// job; see decodeCreate's own doc comment.
type createRequest struct {
	// Raw is the caller's body with its input field stripped, byte for
	// byte otherwise: see translate.StripInput's own doc comment for why
	// input, routinely the largest field in the body, is not stored a
	// second time on top of the items it was already parsed into.
	//
	// Raw is audit material, not a second source of meaning: it can contain
	// bytes Req does not agree with, most visibly a key repeated with two
	// different values, which StripInput passes through verbatim while
	// json.Unmarshal resolves the same repetition to whichever occurrence
	// came last when it built Req. Nothing in this service may parse Raw a
	// second time expecting it to agree field for field with Req or
	// InputItems; the validated meaning of a request lives in those two,
	// never in Raw.
	Raw        []byte
	Req        *translate.ResponseRequest
	InputItems []translate.Item
	// Store and Stream duplicate Req.Stateful() and Req.Stream so a caller
	// building a turn from this request never needs to re-derive either,
	// and so a change to how Stateful defaults cannot silently diverge
	// between the two call sites.
	Store  bool
	Stream bool
	// WantsReasoningEncryptedContent duplicates Req.WantsReasoningEncryptedContent()
	// for the same reason Store and Stream do: a caller sealing output
	// reads this instead of re-walking Req.Include itself.
	WantsReasoningEncryptedContent bool
}

// ownerFor resolves the caller's owner_id from its bearer credential,
// writing and returning ok=false itself on failure so every call site can
// return immediately instead of repeating the same status-code dispatch.
func (s *Server) ownerFor(w http.ResponseWriter, r *http.Request) (ownerID, bearer string, ok bool) {
	// Authentication runs before the body is read at all, so nothing about
	// this request's own shape is known yet, including whether it streams;
	// StartPhaseUnset is what this phase actually has, not a guess dressed
	// up as false.
	timer := obs.StartPhaseUnset(obs.PhaseAuth)
	defer timer.Stop()

	bearer = auth.BearerFromHeader(r.Header.Get("Authorization"))
	ownerID, err := s.deps.Auth.Authenticate(r.Context(), bearer)
	if err != nil {
		if errors.Is(err, auth.ErrUnauthenticated) {
			errUnauthorized("Incorrect API key provided.").write(w)
		} else {
			// A plugin failure that is not the credential itself being
			// rejected - an unreachable introspection endpoint, a JWKS
			// fetch that timed out - is this server's own trouble, not
			// evidence the caller's key is bad.
			errInternal().write(w)
		}
		return "", "", false
	}

	markOwner(r.Context(), ownerID, bearer)
	return ownerID, bearer, true
}

// decodeCreate reads, size-bounds, decodes and shape-validates a
// POST /v1/responses body. It never fails a request over the two questions
// history resolution and the upstream call are responsible for - whether
// the named model exists, whether previous_response_id resolves - only over
// the body's own shape: too large to read, not JSON, missing a required
// field, or naming a parameter this build does not implement.
//
// conversation and background are rejected here, deliberately, with a named
// 400 rather than left to reach a 501 once a handler tries to act on them:
// both are real fields a client can legitimately send, so a 501 on either
// would read as this server being broken rather than as a parameter this
// build does not yet support.
func (s *Server) decodeCreate(r *http.Request) (*createRequest, *apiError) {
	// The request's own stream field, the thing that would let this phase
	// report itself accurately, is exactly what decoding the body below is
	// about to determine; StartPhaseUnset is this phase's only honest
	// starting answer, not a guess dressed up as false. markStreaming runs
	// partway through this function once the body is decoded, but the
	// Timer's own label is fixed at StartPhaseUnset time, before that
	// happens - matching PhaseAuth's identical reasoning rather than
	// trying to backfill a truer answer only some exits from this
	// function would actually have.
	timer := obs.StartPhaseUnset(obs.PhaseValidate)
	defer timer.Stop()

	limited := http.MaxBytesReader(nil, r.Body, s.deps.MaxRequestBytes)
	body, err := io.ReadAll(limited)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return nil, errBadRequest("Request body is too large.", "")
		}
		return nil, errBadRequest("Could not read the request body.", "")
	}

	// StripInput's own object-token check doubles as this layer's "is this
	// even a JSON object" gate: a body that is not JSON at all, one
	// truncated mid-document, and one whose top level is an array or a
	// bare scalar all fail here with the same answer, before a single
	// field is ever inspected.
	raw, err := translate.StripInput(body)
	if err != nil {
		return nil, errBadRequest("Request body must be a JSON object.", "")
	}

	var req translate.ResponseRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, errBadRequest("Request body could not be parsed.", "")
	}

	// Store and Stream are decoded atomically with every other field above:
	// nothing below this point can change what they were on the wire, so
	// marking them now means even a request this function goes on to
	// reject for some other reason (a missing model, an unsupported
	// conversation) still reports what it actually asked for rather than
	// leaving the label unset. Only a failure ABOVE this point - the body
	// never parsing at all - legitimately leaves store and streaming
	// undecided.
	markStore(r.Context(), req.Stateful())
	markStreaming(r.Context(), req.Stream)

	if req.Model == "" {
		return nil, errBadRequest("Missing required parameter: 'model'.", "model")
	}
	hasConversation := jsonFieldPresent(req.Conversation)
	if req.PreviousResponseID != nil && hasConversation {
		return nil, errBadRequest("'previous_response_id' and 'conversation' are mutually exclusive.", "conversation")
	}
	if hasConversation {
		return nil, errBadRequest("'conversation' is not implemented by this build.", "conversation")
	}
	if req.Background {
		return nil, errBadRequest("'background' is not implemented by this build.", "background")
	}

	items, err := translate.ParseInput(req.Input, translate.ParseOptions{OnUnknownType: obs.CountUnknownItemType})
	if err != nil {
		// A non-text content part (an image, a file, ...) is a real,
		// well-formed shape this milestone has chosen not to support, not a
		// shape ParseInput merely failed to make sense of - see
		// translate.ErrUnsupportedContentPart's own doc comment. It gets its
		// own message naming the offending type, rather than the generic
		// "Invalid parameter: 'input'." every other rejection here shares,
		// so a client sending an image learns what is unsupported instead
		// of guessing.
		var unsupported *translate.UnsupportedContentPartError
		if errors.As(err, &unsupported) {
			return nil, errBadRequest(
				fmt.Sprintf("Content part type %q is not supported by this build. Only text content is accepted.", unsupported.PartType),
				"input")
		}
		// A malformed array entry (null, a bare string, a number, ...) names
		// its own index the same way: naming both the field and the exact
		// entry that failed is what lets a client fix its own request
		// instead of guessing which of possibly hundreds of replayed items
		// this rejection is even about.
		var malformed *translate.MalformedInputEntryError
		if errors.As(err, &malformed) {
			return nil, errBadRequest(
				fmt.Sprintf("Invalid parameter: 'input[%d]'. Array entry must be an object.", malformed.Index),
				fmt.Sprintf("input[%d]", malformed.Index))
		}
		return nil, errBadRequest("Invalid parameter: 'input'.", "input")
	}

	return &createRequest{
		Raw:                            raw,
		Req:                            &req,
		InputItems:                     items,
		Store:                          req.Stateful(),
		Stream:                         req.Stream,
		WantsReasoningEncryptedContent: req.WantsReasoningEncryptedContent(),
	}, nil
}

// jsonFieldPresent reports whether raw carries a real value rather than
// being absent or an explicit JSON null. A client that omits a field and
// one that sends it as null are making the same claim - "I have nothing to
// say about this" - and json.RawMessage does not collapse the two on its
// own: unlike a typed field, it stores the four literal bytes "null" rather
// than leaving itself at its own zero value.
func jsonFieldPresent(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && string(trimmed) != "null"
}

// createResponse serves POST /v1/responses. Identity and shape are settled
// here, then dispatched by req.Stream: create_sync.go's createSync answers a
// stream:false call in full, create_stream.go's createStreaming a stream:true
// one.
//
// The stream slot is acquired here, on this branch only, not by a route-level
// middleware: whether this request streams is not knowable until decodeCreate
// has already run, so a middleware sitting in front of both branches has no
// way to gate one without also gating the other - which is exactly how a
// non-streaming create came to hold a slot for the length of its own upstream
// call, turning away a genuine streaming client while active_streams (the
// documented autoscaling signal) read a number with no open stream behind it.
// Acquiring here instead means the non-streaming branch below never touches
// the gate at all. Release is createStreaming's own responsibility, not a
// defer here: that function runs synchronously against this same
// ResponseWriter and does not return until its own emitter has closed the
// stream, so releasing inside it - after the stream has genuinely ended,
// never merely once a handler happened to return - is releasing at exactly
// the same point a defer registered here would, with the added benefit of
// staying next to the emitter it is actually paired with.
func (s *Server) createResponse(w http.ResponseWriter, r *http.Request) {
	if !s.shutdownGate(w) {
		return
	}
	ownerID, bearer, ok := s.ownerFor(w, r)
	if !ok {
		return
	}
	req, apiErr := s.decodeCreate(r)
	if apiErr != nil {
		apiErr.write(w)
		return
	}
	if req.Stream {
		if !s.deps.Streams.TryAcquireOrReject(w) {
			return
		}
		s.createStreaming(w, r, ownerID, bearer, req)
		return
	}
	s.createSync(w, r, ownerID, bearer, req)
}
