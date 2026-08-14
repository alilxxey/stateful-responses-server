package api

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"

	"github.com/stateful-responses/stateful-responses-server/internal/ids"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
	"github.com/stateful-responses/stateful-responses-server/internal/translate"
)

// maxListLimit is the largest page listInputItems ever hands back, and
// parseListParams' own clamp ceiling for a caller-supplied limit above it.
// The Responses API's own list contract allows a much larger maximum; this
// build fixes one value for both the clamp and the default so a caller that
// never sets limit at all gets the same page size as one that explicitly
// asks for the ceiling.
const maxListLimit = 20

// listParams is parseListParams' own validated result: a limit already
// clamped into range, a direction, and an opaque cursor id still unresolved
// to a row (listInputItems resolves it against the response actually named
// in the URL, not here, since a cursor from a foreign response must answer
// exactly like a missing one - see errNotFound's own doc comment).
type listParams struct {
	Limit int
	Order store.SortOrder
	After *string
}

// deletedResponse is the wire shape DELETE /v1/responses/{response_id}
// answers with on success: the OpenAI Responses API's own deletion receipt,
// echoing the id that was actually removed rather than merely a bare 204,
// so a client can log or display which turn just left its history.
type deletedResponse struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Deleted bool   `json:"deleted"`
}

// resolveResponseID runs the two checks every /v1/responses/{response_id}
// route shares before it ever touches storage: a valid credential, and an id
// shaped the way ids.Mint would have produced one. ids.Valid's own doc
// comment states why this belongs ahead of any query: a malformed or
// hostile id is rejected for free, without spending a database round trip or
// a log line on input that could never have named a real row.
func (s *Server) resolveResponseID(w http.ResponseWriter, r *http.Request) (ownerID, id string, ok bool) {
	ownerID, _, ok = s.ownerFor(w, r)
	if !ok {
		return "", "", false
	}
	id = chi.URLParam(r, "response_id")
	if !ids.Valid(id) {
		errNotFound().write(w)
		return "", "", false
	}
	return ownerID, id, true
}

// decodeOptional unmarshals raw into a fresh *T, or returns nil when raw
// carries no bytes at all. Every nullable jsonb column on a stored response
// (usage, error, incomplete_details) and the raw request body share this
// same "absent means nil, present means decode" shape, so one generic
// function serves all three instead of three near-identical copies that
// could drift on how each one treats an empty column.
func decodeOptional[T any](raw json.RawMessage) (*T, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var v T
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, err
	}
	return &v, nil
}

// outputItemsFromStored rebuilds the Output field of a retrieved response
// from a response's full row set. ListResponseItems returns both the input
// a client sent and the output a turn produced, ordered origin then seq
// (replay order); a client that already holds its own input does not need
// it echoed back inside response.output a second time, so this keeps only
// the rows this turn itself produced.
func outputItemsFromStored(rows []store.Item) ([]translate.Item, error) {
	out := make([]translate.Item, 0, len(rows))
	for _, row := range rows {
		if row.Origin != store.OriginOutput {
			continue
		}
		item, err := translate.FromStored(row.Type, row.Payload)
		if err != nil {
			return nil, fmt.Errorf("decode output item %q: %w", row.ID, err)
		}
		out = append(out, item)
	}
	return out, nil
}

// assembleStoredResponse turns one stored response row plus its already
// filtered output items back into the object a client reads, sharing
// translate.AssembleResponse with both create paths so a retrieved response
// is built by the exact same assembly rule a freshly created one is, rather
// than a second implementation that could render the two differently for
// the same underlying data.
//
// The returned bool answers WantsReasoningEncryptedContent for the SAME
// decoded request this function already needed for AssembleOptions: the
// row's OWN create call's own include list, since sealing an output item is
// a decision made once, at create time, for the turn that produced it —
// never anything the RETRIEVING request itself carries, as this endpoint
// takes no include parameter of its own. The caller must reseal output
// before this turn's own stored (always plaintext — see
// sealReasoningItems' own doc comment) reasoning text ever reaches the
// wire, exactly as create already does for a freshly produced turn.
//
// InstructionsApplied is recomputed here rather than read off a stored flag,
// because none is kept: responses.instructions holds whatever the client's
// own request set for this specific turn regardless of whether that turn's
// render actually used it (openTurn writes the column unconditionally), and
// only a turn with no previous_response_id ever renders its own instructions
// as the leading message - every follow-up turn already carries its
// conversation's instructions inside the history it builds on, so a resend
// is stripped before rendering (see translate.AssembleOptions'
// InstructionsApplied field for the full rule). PreviousResponseID being nil
// is exactly the condition that made this true for the request that produced
// this row, so reapplying it here reproduces the same client-visible
// instructions field the original create call reported, not a new answer to
// a question retrieval only pretends to re-derive.
func assembleStoredResponse(resp store.Response, output []translate.Item) (*translate.Response, bool, error) {
	req, err := decodeOptional[translate.ResponseRequest](resp.RequestRaw)
	if err != nil {
		return nil, false, fmt.Errorf("decode stored request: %w", err)
	}
	if req == nil {
		req = &translate.ResponseRequest{}
	}
	usage, err := decodeOptional[translate.Usage](resp.Usage)
	if err != nil {
		return nil, false, fmt.Errorf("decode stored usage: %w", err)
	}
	respErr, err := decodeOptional[translate.ResponseError](resp.Error)
	if err != nil {
		return nil, false, fmt.Errorf("decode stored error: %w", err)
	}
	incomplete, err := decodeOptional[translate.IncompleteDetails](resp.IncompleteDetails)
	if err != nil {
		return nil, false, fmt.Errorf("decode stored incomplete details: %w", err)
	}

	var conversationID string
	if resp.ConversationID != nil {
		conversationID = *resp.ConversationID
	}

	opts := translate.AssembleOptions{
		ID:                  resp.ID,
		CreatedAt:           resp.CreatedAt,
		Model:               resp.Model,
		Request:             req,
		InstructionsApplied: resp.PreviousResponseID == nil,
		ToolsRaw:            json.RawMessage(resp.ToolsRaw),
		// A response only ever reaches this function by having been read
		// back out of the store, which only ever happens for a turn that was
		// itself persisted; Store is therefore always true here, the same
		// way a background turn's own resolved value (never Request's raw
		// field) is what AssembleOptions.Store already documents belongs in
		// this slot.
		Store:              true,
		Background:         resp.Background,
		ConversationID:     conversationID,
		PreviousResponseID: resp.PreviousResponseID,
		Output:             output,
		Usage:              usage,
		Status:             string(resp.Status),
		Error:              respErr,
		Incomplete:         incomplete,
	}
	return translate.AssembleResponse(opts), req.WantsReasoningEncryptedContent(), nil
}

// getResponse serves GET /v1/responses/{response_id}: resolve the caller and
// the id shape, load the row and its items under the owner filter that makes
// a foreign id answer exactly like a missing one, then reassemble the same
// object shape a create call returns. Only output items are rebuilt through
// translate.FromStored; ListResponseItems' input rows are read only to reach
// them, since a client already holds the input it sent and response.output
// never echoes it.
//
// Sealing runs here exactly as it runs on create: a stored row's own output
// items are always plaintext (see sealReasoningItems' own doc comment on
// why the stored copy must stay that way), so a turn created with
// reasoning.encrypted_content requested must be resealed on every retrieve,
// not only on the create call that produced it, or this endpoint hands back
// the exact chain-of-thought text the token exists to keep off the wire.
func (s *Server) getResponse(w http.ResponseWriter, r *http.Request) {
	ownerID, id, ok := s.resolveResponseID(w, r)
	if !ok {
		return
	}

	st, err := s.store()
	if err != nil {
		errorFromStore(err).write(w)
		return
	}
	ctx := r.Context()

	resp, err := st.GetResponse(ctx, ownerID, id)
	if err != nil {
		errorFromStore(err).write(w)
		return
	}

	rows, err := st.ListResponseItems(ctx, ownerID, id)
	if err != nil {
		errorFromStore(err).write(w)
		return
	}
	output, err := outputItemsFromStored(rows)
	if err != nil {
		s.log.Error("get response: decode output items", slog.String("response_id", id), slog.Any("error", err))
		errInternal().write(w)
		return
	}

	obj, wantsSeal, err := assembleStoredResponse(resp, output)
	if err != nil {
		s.log.Error("get response: assemble response", slog.String("response_id", id), slog.Any("error", err))
		errInternal().write(w)
		return
	}
	obj = s.sealReasoningOutput(obj, ownerID, wantsSeal)
	writeJSON(w, http.StatusOK, obj)
}

// deleteResponse serves DELETE /v1/responses/{response_id}. store.Store's
// own tenancy contract already turns "no row matched this owner" into
// store.ErrNotFound rather than reporting success on zero rows (see
// internal/store's own package doc comment), so a second delete of the same
// id, or one aimed at a response this owner never had, answers 404 through
// the same errorFromStore mapping every other not-found case here uses -
// never a 200 that merely repeats what the first call already did.
func (s *Server) deleteResponse(w http.ResponseWriter, r *http.Request) {
	ownerID, id, ok := s.resolveResponseID(w, r)
	if !ok {
		return
	}

	st, err := s.store()
	if err != nil {
		errorFromStore(err).write(w)
		return
	}

	if err := st.DeleteResponse(r.Context(), ownerID, id); err != nil {
		errorFromStore(err).write(w)
		return
	}

	writeJSON(w, http.StatusOK, deletedResponse{ID: id, Object: "response", Deleted: true})
}

// parseListParams validates the three query parameters listInputItems reads:
// limit clamped down from above but rejected outright from below (a caller
// asking for more than this build serves gets a smaller page rather than an
// error, but a caller asking for zero or fewer items has made a request this
// endpoint cannot satisfy at all), order restricted to the two directions
// the store actually implements, and after checked only for shape here -
// ids.Valid, the same cheap pre-filter resolveResponseID already applies to
// the path parameter - since resolving it to a real row is listInputItems'
// own job, not this function's.
func parseListParams(r *http.Request) (listParams, *apiError) {
	q := r.URL.Query()

	limit := maxListLimit
	if raw := q.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			return listParams{}, errBadRequest("Invalid parameter: 'limit'. Must be an integer.", "limit")
		}
		if n < 1 {
			return listParams{}, errBadRequest("Invalid parameter: 'limit'. Must be at least 1.", "limit")
		}
		if n > maxListLimit {
			n = maxListLimit
		}
		limit = n
	}

	order := store.OrderDesc
	if raw := q.Get("order"); raw != "" {
		switch raw {
		case "asc":
			order = store.OrderAsc
		case "desc":
			order = store.OrderDesc
		default:
			return listParams{}, errBadRequest("Invalid parameter: 'order'. Must be 'asc' or 'desc'.", "order")
		}
	}

	var after *string
	if raw := q.Get("after"); raw != "" {
		if !ids.Valid(raw) {
			return listParams{}, errBadRequest("Invalid parameter: 'after'.", "after")
		}
		after = &raw
	}

	return listParams{Limit: limit, Order: order, After: after}, nil
}

// listInputItems serves GET /v1/responses/{response_id}/input_items.
//
// The response is resolved before any item is read, so a foreign or missing
// response_id is a 404 before after is ever looked at. after itself, once
// shape-valid, is resolved to the row it names and checked two ways before
// its (seq, id) becomes the page's keyset boundary: it must belong to THIS
// response, and it must be one of this response's own input rows, not an
// output row that merely happens to share the response - origin has its own
// independent seq numbering (see store.Item's own doc comment), so an output
// row's seq means nothing as a boundary over the input-only rows this query
// scans. Either mismatch answers exactly like an after that never existed at
// all: confirming that the id belongs to a different response, or to this
// response's output instead of its input, would hand a caller information
// about a row it has no right to learn from this endpoint - the same
// tenancy-hiding shape errNotFound's own doc comment states for a response
// id.
//
// The store is asked for one row more than the page size so has_more can be
// answered from the fetch itself rather than a second query: a full extra
// row means there is a next page, and it is trimmed back off before the
// items are ever rendered.
//
// A stored input row is always plaintext, the same as a stored output row
// (see sealReasoningItems' own doc comment): a client can echo a sealed
// reasoning item back as its own INPUT, and openTurn's own translate.
// UnsealReasoning call decrypts it UNCONDITIONALLY, regardless of whether
// this turn's own request asked for reasoning.encrypted_content at all — a
// store:true turn with no include field can still receive and persist an
// echoed token from a wholly unrelated earlier turn. So unlike getResponse,
// which reseals an OUTPUT item under THIS turn's own include decision (the
// only decision that produced it), an INPUT row's own originating include
// preference is not recoverable from the stored row at all: UnsealReasoning
// clears EncryptedContent the instant it opens one, and this endpoint has
// no way to tell "this text arrived as a fresh plaintext echo" from "this
// text arrived sealed and was just decrypted for rendering." Every
// reasoning item this endpoint can ever surface is therefore resealed
// whenever this deployment has a sealer configured at all — sealReasoningInItems'
// own s.deps.Sealer == nil check is what turns this into a true no-op on a
// deployment with no sealing feature enabled. Left unsealed, this endpoint
// is a general decryption oracle for any token its owner holds: echo the
// token into a store:true turn's own input, then list that turn's own
// input_items, and three ordinary requests turn ciphertext back into the
// exact chain-of-thought text it exists to keep off the wire.
func (s *Server) listInputItems(w http.ResponseWriter, r *http.Request) {
	ownerID, id, ok := s.resolveResponseID(w, r)
	if !ok {
		return
	}

	params, apiErr := parseListParams(r)
	if apiErr != nil {
		apiErr.write(w)
		return
	}

	st, err := s.store()
	if err != nil {
		errorFromStore(err).write(w)
		return
	}
	ctx := r.Context()

	if _, err := st.GetResponse(ctx, ownerID, id); err != nil {
		errorFromStore(err).write(w)
		return
	}

	page := store.InputItemPage{ResponseID: id, Limit: params.Limit + 1, Order: params.Order}
	if params.After != nil {
		cursor, err := st.GetItem(ctx, ownerID, *params.After)
		if err != nil {
			errorFromStore(err).write(w)
			return
		}
		if cursor.ResponseID != id || cursor.Origin != store.OriginInput {
			errNotFound().write(w)
			return
		}
		seq, cursorID := cursor.Seq, cursor.ID
		page.AfterSeq = &seq
		page.AfterID = &cursorID
	}

	rows, err := st.ListInputItems(ctx, ownerID, page)
	if err != nil {
		errorFromStore(err).write(w)
		return
	}

	hasMore := len(rows) > params.Limit
	if hasMore {
		rows = rows[:params.Limit]
	}

	items := make([]translate.Item, 0, len(rows))
	rowIDs := make([]string, 0, len(rows))
	for _, row := range rows {
		item, err := translate.FromStored(row.Type, row.Payload)
		if err != nil {
			s.log.Error("list input items: decode item", slog.String("item_id", row.ID), slog.Any("error", err))
			errInternal().write(w)
			return
		}
		// item_reference is the one modelled kind stampItemIDs deliberately
		// never stamps (its own id field names what it points AT, not its
		// own identity), and an item this build's translate layer never
		// learned to model at all carries no typed id field for SetID to
		// reach - see that method's own doc comment on why it is a
		// documented no-op there rather than a rewrite of raw bytes it
		// cannot safely perform. Stamping the row's own id here repairs the
		// former (an item_reference a client sent with no id of its own) and
		// is a harmless no-op for the latter; either way this only ever runs
		// when the item's own accessor already reports it has nothing.
		if item.ID() == "" {
			item.SetID(row.ID)
		}
		items = append(items, item)
		rowIDs = append(rowIDs, row.ID)
	}

	// wantsSeal is unconditionally true: see this function's own doc comment
	// for why an input row carries no recoverable per-item include decision
	// to gate on, unlike getResponse's own output items.
	items = s.sealReasoningInItems(items, ownerID, true)
	writeJSON(w, http.StatusOK, newListEnvelope(items, rowIDs, hasMore))
}
