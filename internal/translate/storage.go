package translate

import (
	"bytes"
	"encoding/json"
)

// StoredItem is the column tuple internal/store persists one Item as. Type,
// Role and CallID are the columns a query can filter or index on directly;
// Payload is the item's own JSON body and nothing inside it is ever matched
// by a query, only rendered back out.
//
// Role and CallID are pointers because both columns are nullable: a message
// carries a role and no call id, a function call or its output carries a
// call id and no role, and a reasoning item, an item reference or an
// unmodelled item carries neither. A caller that finds both nil has not hit
// a bug; it has an item kind that correlates through neither column.
type StoredItem struct {
	Type    string
	Role    *string
	CallID  *string
	Payload json.RawMessage
}

// ToStored maps an in-memory Item onto the column tuple it is written as.
// Payload is exactly Item's own MarshalJSON output: a modelled item is
// re-encoded from its typed fields in their fixed struct order, an Unknown
// item is its stored bytes untouched, so a type this layer does not model
// still reproduces byte for byte on the way back out through FromStored.
//
// ToStored does not decide the row's creation timestamp: that field is not
// part of this tuple, and lives on the caller's side of this seam, in
// whatever assembles a full store.Item for AppendItems. That caller is the
// one place a retried batch write either supplies the same timestamp and
// stays idempotent, or defaults it to the clock and does not; this function
// has no clock to default it with even if it wanted to.
func ToStored(item Item) (StoredItem, error) {
	payload, err := json.Marshal(item)
	if err != nil {
		return StoredItem{}, err
	}

	out := StoredItem{Payload: payload}
	switch {
	case item.Message != nil:
		out.Type = ItemTypeMessage
		role := item.Message.Role
		out.Role = &role
	case item.FunctionCall != nil:
		out.Type = ItemTypeFunctionCall
		callID := item.FunctionCall.CallID
		out.CallID = &callID
	case item.FunctionCallOutput != nil:
		out.Type = ItemTypeFunctionCallOutput
		callID := item.FunctionCallOutput.CallID
		out.CallID = &callID
	case item.Reasoning != nil:
		out.Type = ItemTypeReasoning
	case item.Reference != nil:
		out.Type = ItemTypeItemReference
	default:
		out.Type = item.Type
		if out.Type == "" {
			out.Type = unknownTypeLabel
		}
	}
	return out, nil
}

// FromStored rebuilds an Item from a row's type column and payload bytes.
// It never fails the read: a row this build's Item.UnmarshalJSON cannot
// make sense of, whether because a future version of this service wrote a
// shape this one does not model or because the bytes are not JSON at all,
// comes back as an Unknown item carrying the raw payload rather than an
// error. A read that could fail on one such row would take a client's
// entire replayed history hostage to it.
//
// The itemType argument is only ever used on that failure path: an
// Unmarshal that succeeds recovers the item's type from the payload itself
// (the same peek Item.UnmarshalJSON always does), the same as any other
// caller of it. It exists so the fallback item still carries the type its
// row was filed under instead of collapsing every unparseable payload into
// one indistinguishable label.
func FromStored(itemType string, payload json.RawMessage) (Item, error) {
	var item Item
	if err := json.Unmarshal(payload, &item); err == nil {
		return item, nil
	}

	t := itemType
	if t == "" {
		t = unknownTypeLabel
	}
	return Item{Type: t, Unknown: append(json.RawMessage(nil), bytes.TrimSpace(payload)...)}, nil
}
