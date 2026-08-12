package ids

import (
	"strings"
	"testing"
)

func TestMintProducesValidIDs(t *testing.T) {
	prefixes := []string{
		PrefixResponse,
		PrefixMessage,
		PrefixFunctionCall,
		PrefixFunctionCallOutput,
		PrefixReasoning,
		PrefixToolCall,
		PrefixConversation,
		PrefixItem,
	}

	for _, prefix := range prefixes {
		t.Run("prefix_"+strings.ReplaceAll(prefix, "_", ""), func(t *testing.T) {
			id := Mint(prefix)
			if len(id) > MaxLen {
				t.Errorf("Mint(%q) produced id of length %d, want <= %d", prefix, len(id), MaxLen)
			}
			if !Valid(id) {
				t.Errorf("Mint(%q) produced invalid id: %q", prefix, id)
			}
		})
	}
}

func TestMintProducesUniqueIDs(t *testing.T) {
	seen := make(map[string]bool)
	count := 10000

	for i := 0; i < count; i++ {
		id := Mint(PrefixResponse)
		if seen[id] {
			t.Errorf("Mint produced duplicate id: %q", id)
		}
		seen[id] = true
	}

	if len(seen) != count {
		t.Errorf("got %d unique ids, want %d", len(seen), count)
	}
}

func TestValidRejectsEmptyString(t *testing.T) {
	if Valid("") {
		t.Error("Valid(\"\") should return false")
	}
}

func TestValidRejectsLongStrings(t *testing.T) {
	longID := "a"
	for len(longID) <= MaxLen {
		longID += "a"
	}
	if Valid(longID) {
		t.Errorf("Valid() should reject string of length %d (> MaxLen=%d)", len(longID), MaxLen)
	}
}

func TestValidRejectsSpaces(t *testing.T) {
	if Valid("resp_ 01234567890123456789") {
		t.Error("Valid() should reject ids with spaces")
	}
}

func TestValidRejectsNewlines(t *testing.T) {
	if Valid("resp_0123\n4567890123456789") {
		t.Error("Valid() should reject ids with newlines")
	}
}

func TestValidRejectsInvalidCharacters(t *testing.T) {
	testCases := []string{
		"resp_@invalid",
		"resp_#invalid",
		"resp_$invalid",
		"resp_%invalid",
		"resp_&invalid",
		"resp_*invalid",
		"resp_!invalid",
		"resp_.invalid",
		"resp_:invalid",
		"resp_/invalid",
	}

	for _, id := range testCases {
		if Valid(id) {
			t.Errorf("Valid(%q) should return false for invalid character", id)
		}
	}
}

func TestValidAcceptsValidIDs(t *testing.T) {
	validIDs := []string{
		"resp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"msg_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"fc_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"fco_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"rs_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"call_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"conv_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		"a",
		"A",
		"0",
		"_",
		"-",
		"resp_with_underscores",
		"resp-with-dashes",
		"resp_MixedCase123",
	}

	for _, id := range validIDs {
		if !Valid(id) {
			t.Errorf("Valid(%q) should return true for valid id", id)
		}
	}
}

func TestMintPanicsBreachy(t *testing.T) {
	longPrefix := strings.Repeat("x", 39)
	defer func() {
		if r := recover(); r == nil {
			t.Error("Mint() should panic for prefix that exceeds MaxLen, but did not")
		}
	}()
	Mint(longPrefix)
}

func TestMintDoesNotPanicLongestPrefix(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("Mint() should not panic for longest declared prefix, but got panic: %v", r)
		}
	}()
	id := Mint(PrefixResponse)
	if len(id) > MaxLen {
		t.Errorf("longest declared prefix produced id of length %d, exceeds MaxLen %d", len(id), MaxLen)
	}
}
