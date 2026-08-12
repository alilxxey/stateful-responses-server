// Package ids mints the identifiers this service hands to clients. One
// implementation on purpose: two minting paths is how a 449 character
// identifier reached production and made a session unreplayable.
package ids

import (
	"crypto/rand"
	"fmt"
	"strings"

	"github.com/oklog/ulid/v2"
)

const (
	PrefixResponse           = "resp_"
	PrefixMessage            = "msg_"
	PrefixFunctionCall       = "fc_"
	PrefixFunctionCallOutput = "fco_"
	PrefixReasoning          = "rs_"
	PrefixToolCall           = "call_"
	PrefixConversation       = "conv_"
	// PrefixItem mints a STORAGE-ROW identity only, never an item's own
	// semantic id: it exists for internal/api's rowID (persist.go), the one
	// caller that needs a distinct primary key for a stored item whose own
	// typed identity is legitimately empty (an unmodelled item type, or an
	// item_reference a client sent with no id of its own) - see rowID's own
	// doc comment for why leaving that column empty let two such items in
	// one batch collide and silently drop the second.
	PrefixItem = "item_"
)

// MaxLen is the hard ceiling. A ULID is 26 characters, so every prefix leaves
// headroom and no caller may pack state into an id.
const MaxLen = 64

func Mint(prefix string) string {
	ulidStr := ulid.MustNew(ulid.Now(), rand.Reader).String()
	id := prefix + ulidStr
	if len(id) > MaxLen {
		panic(fmt.Sprintf("id minting: prefix %q produces id of length %d, exceeds MaxLen %d", prefix, len(id), MaxLen))
	}
	return id
}

// Valid is a cheap pre-filter: it rejects malformed and hostile input before
// sending it to the query path and log, saving a database roundtrip on invalid ids.
func Valid(id string) bool {
	if id == "" || len(id) > MaxLen || strings.ContainsAny(id, " \t\r\n\x00") {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
}
