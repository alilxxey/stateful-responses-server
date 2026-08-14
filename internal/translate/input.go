package translate

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

// ParseOptions carries the one hook ParseInput needs beyond the raw bytes: a
// callback fired once per item whose wire shape this layer does not model,
// so a caller can count how often the spec has moved past what this service
// understands without any of it ever becoming a client-facing error.
type ParseOptions struct {
	OnUnknownType func(itemType string)
}

// ErrMalformedInputEntry marks an input array entry that is not a JSON
// object at all — null, a bare string, a number, a bool, a nested array —
// none of which any future item type this service ever defines could be,
// since every item this API has ever modelled, and every one it ever will,
// is a JSON object. Unlike an object this layer merely does not recognise
// (which degrades silently — see parseInputItem's own doc comment), there
// is nothing here to degrade INTO: coercing one into a stored row produces
// SQL NULL against a payload column declared NOT NULL, several layers
// downstream of where a client could ever see or fix it.
var ErrMalformedInputEntry = errors.New("translate: input array entry is not a JSON object")

// MalformedInputEntryError names the array INDEX ErrMalformedInputEntry was
// raised for, so a caller building a client-facing message can name exactly
// which entry was rejected without re-parsing the request or the error
// string — the same pattern UnsupportedContentPartError already uses for
// the content-part rejection this array-entry rejection sits alongside.
type MalformedInputEntryError struct {
	Index int
}

func (e *MalformedInputEntryError) Error() string {
	return fmt.Sprintf("translate: input[%d] is not a JSON object", e.Index)
}

func (e *MalformedInputEntryError) Unwrap() error { return ErrMalformedInputEntry }

// ParseInput decodes a Responses request's input field. Real clients send it
// in whichever of three shapes suits their SDK: a bare string standing for
// one user turn, an array of items (the common case, since it is how a
// client replays its whole prior history on every turn), or a single item
// object sent unwrapped. Absent or empty input is a turn with no new items,
// not an error.
//
// Nothing here ever fails a request over an item shape it merely does not
// recognise: only JSON that does not parse, an array entry that is not even
// a JSON object (see parseInputItem), a non-text content part
// (ErrUnsupportedContentPart, a deliberate M1 scope decision rather than an
// unrecognised shape), or a bare top-level object with no evidence at all
// of being an item, is rejected as a client error. A malformed-but-still-an-
// object array entry gets the lenient treatment even when it individually
// would have failed to parse, because it is one piece of replayed history
// rather than the whole of the client's turn; see parseInputItem.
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
		for idx, entry := range entries {
			item, err := parseInputItem(entry, opts)
			if err != nil {
				// ErrMalformedInputEntry carries no index of its own -
				// parseInputItem has no way to know its position in entries -
				// so this loop, the one place that does, attaches it here
				// rather than leaving the caller to re-derive it from an
				// error string.
				if errors.Is(err, ErrMalformedInputEntry) {
					return nil, &MalformedInputEntryError{Index: idx}
				}
				return nil, fmt.Errorf("translate: input[%d]: %w", idx, err)
			}
			items = append(items, item)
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

// UnsealReasoning walks items and, for every reasoning item carrying an
// EncryptedContent token, turns it back into the plaintext Content the
// stored path would have produced for the identical turn — the replay half
// of sealed reasoning (see internal/sealed): a client that got no history
// stored for it has nothing to send back except whatever token this
// service handed it, and the turn's own prompt needs that token resolved
// to real text before rendering, the same as a stored reasoning item
// already is once history is rebuilt from items.
//
// open performs the actual decrypt-and-authenticate step and is injected
// rather than called into internal/sealed directly, for the same reason
// AccumulatorOptions injects MintID rather than this package calling
// ids.Mint itself (accumulator.go's own doc comment): a pure, IO-free
// translator carries no dependency on a cryptographic authority, and here
// that authority also needs the caller's own authenticated owner id, which
// this package never sees at all. open == nil is treated exactly like
// every call failing to open: no deployment has sealing configured, so no
// echoed token can ever be genuine, and the items carrying one degrade the
// same way a tampered one would.
//
// A token open cannot make sense of — the wrong owner, a tampered or
// truncated blob, one minted under a key this deployment no longer holds —
// degrades that ONE item rather than the whole turn: onFailure fires once
// per drop so a caller can count it, and Content is left exactly as it
// arrived rather than surfacing partial or wrong bytes. "As it arrived" is
// not a promise that it is empty: a client is free to send plaintext
// Content alongside a token this layer cannot open (a bogus or foreign one,
// say), and that plaintext is the client's own, already-accepted input,
// untouched by this function either way — see input.go's own ParseInput,
// which has never rejected a reasoning item for carrying real text. A
// reasoning item with no EncryptedContent at all — the ordinary case, an
// item freshly produced this turn, or one whose history came from this
// service's own storage rather than a client echo — is untouched.
//
// EncryptedContent is cleared on a SUCCESSFUL open, once its own bytes have
// done their one job of recovering Content: a store:true turn that persists
// this item (because a client echoed a sealed one back mid-conversation)
// would otherwise keep the token sitting next to the plaintext it decrypts
// to in every later read of that row, an unnecessary reappearance of the
// same ciphertext this feature exists to keep out of the way rather than
// to also archive.
func UnsealReasoning(items []Item, open func(itemID, token string) ([]byte, error), onFailure func()) {
	for i := range items {
		r := items[i].Reasoning
		if r == nil || r.EncryptedContent == nil {
			continue
		}
		var plaintext []byte
		var err error
		if open != nil {
			plaintext, err = open(r.ID, *r.EncryptedContent)
		} else {
			err = fmt.Errorf("translate: unseal reasoning: no sealer configured")
		}
		if err != nil {
			if onFailure != nil {
				onFailure()
			}
			continue
		}
		r.Content = []ReasoningText{{Type: PartTypeReasoningText, Text: string(plaintext)}}
		r.EncryptedContent = nil
	}
}

// parseInputItem converts one array entry into an Item. It fails only for
// two reasons, both deliberately narrow: the entry is not a JSON object at
// all (null, a bare string, a number, a bool, a nested array — none of
// which any future item type could ever be, so there is nothing to degrade
// into), or it names a content part this build recognises and refuses on
// purpose (ErrUnsupportedContentPart). Every other failure to make sense of
// an object entry — a wholly unmodelled type, or a known type whose own
// field contradicts its shape — degrades to Item{Type: unknownTypeLabel,
// Unknown: raw} instead of failing the request: a client replays its entire
// history on every turn, so rejecting one item it added since this
// service's last release would turn a working session into a permanently
// broken one. Item's own UnmarshalJSON already does the same for a type it
// merely does not model.
func parseInputItem(raw json.RawMessage, opts ParseOptions) (Item, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return Item{}, ErrMalformedInputEntry
	}

	var item Item
	if err := json.Unmarshal(raw, &item); err != nil {
		if errors.Is(err, ErrUnsupportedContentPart) {
			return Item{}, err
		}
		item = Item{Type: unknownTypeLabel, Unknown: append(json.RawMessage(nil), trimmed...)}
	}
	if len(item.Unknown) > 0 && opts.OnUnknownType != nil {
		opts.OnUnknownType(item.Type)
	}
	return item, nil
}
