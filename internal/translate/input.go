package translate

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// ParseOptions carries the one hook ParseInput needs beyond the raw bytes: a
// callback fired once per item whose wire shape this layer does not model,
// so a caller can count how often the spec has moved past what this service
// understands without any of it ever becoming a client-facing error.
type ParseOptions struct {
	OnUnknownType func(itemType string)
}

// ParseInput decodes a Responses request's input field. Real clients send it
// in whichever of three shapes suits their SDK: a bare string standing for
// one user turn, an array of items (the common case, since it is how a
// client replays its whole prior history on every turn), or a single item
// object sent unwrapped. Absent or empty input is a turn with no new items,
// not an error.
//
// Nothing here ever fails a request over an item shape it merely does not
// recognise: only JSON that does not parse, or a bare top-level object with
// no evidence at all of being an item, is rejected as a client error. An
// array entry gets the lenient treatment even when it individually would
// have failed to parse, because it is one piece of replayed history rather
// than the whole of the client's turn; see parseInputItem.
func ParseInput(raw json.RawMessage, opts ParseOptions) ([]Item, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil
	}

	switch trimmed[0] {
	case '"':
		var text string
		if err := json.Unmarshal(trimmed, &text); err != nil {
			return nil, fmt.Errorf("translate: input: %w", err)
		}
		return []Item{{
			Type: ItemTypeMessage,
			Message: &MessageItem{
				Role:    ChatRoleUser,
				Content: []ContentPart{NewInputText(text)},
			},
		}}, nil

	case '[':
		var entries []json.RawMessage
		if err := json.Unmarshal(trimmed, &entries); err != nil {
			return nil, fmt.Errorf("translate: input: %w", err)
		}
		items := make([]Item, 0, len(entries))
		for _, entry := range entries {
			items = append(items, parseInputItem(entry, opts))
		}
		return items, nil

	case '{':
		var item Item
		if err := json.Unmarshal(trimmed, &item); err != nil {
			return nil, err
		}
		// unknownTypeLabel here means the object carried no type, role or id
		// at all: nothing to route it as. Inside an array that is still a
		// history entry worth preserving, but as the WHOLE of a turn it is
		// not recognisable as an item, so it is a client error rather than
		// a silent pass-through.
		if item.Type == unknownTypeLabel {
			return nil, fmt.Errorf("translate: input: object has neither type, role nor id")
		}
		if len(item.Unknown) > 0 && opts.OnUnknownType != nil {
			opts.OnUnknownType(item.Type)
		}
		return []Item{item}, nil

	default:
		return nil, fmt.Errorf("translate: input: field is not a string, object or array")
	}
}

// parseInputItem converts one array entry into an Item, never failing: a
// client replays its entire history on every turn, so rejecting one item it
// added since this service's last release would turn a working session into
// a permanently broken one. Whatever this layer cannot make sense of, be it
// a wholly unmodelled type or an entry that will not even unmarshal,
// degrades to Item{Type: unknownTypeLabel, Unknown: raw} instead of failing
// the request; Item's own UnmarshalJSON already does the same for a type it
// merely does not model, so only the unmarshal failure path needs handling
// here.
func parseInputItem(raw json.RawMessage, opts ParseOptions) Item {
	var item Item
	if err := json.Unmarshal(raw, &item); err != nil {
		item = Item{Type: unknownTypeLabel, Unknown: append(json.RawMessage(nil), bytes.TrimSpace(raw)...)}
	}
	if len(item.Unknown) > 0 && opts.OnUnknownType != nil {
		opts.OnUnknownType(item.Type)
	}
	return item
}
