package upstream

import (
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/reasoning"
)

// TestReasoningModeConstantsMatchLeafPackage pins upstream.ReasoningMode's
// three values to the reasoning package's own mode constants, byte for
// byte. The two sets exist because upstream owns the config-facing type
// and reasoning is a leaf that owns none of this project's types; letting
// them drift apart silently would mean a caller building a Splitter from
// an upstream-typed mode string picks a different behaviour than the one
// its own config claims.
func TestReasoningModeConstantsMatchLeafPackage(t *testing.T) {
	cases := []struct {
		name     string
		upstream ReasoningMode
		leaf     string
	}{
		{"auto", ReasoningAuto, reasoning.ModeAuto},
		{"content_field", ReasoningContentField, reasoning.ModeContentField},
		{"inline_think_tags", ReasoningInlineThinkTags, reasoning.ModeInlineThink},
		{"inline_think_tags_preseeded", ReasoningInlineThinkTagsPreseeded, reasoning.ModeInlineThinkPreseeded},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got, want := string(c.upstream), c.leaf; got != want {
				t.Fatalf("upstream.%s = %q, reasoning leaf constant = %q, want equal", c.name, got, want)
			}
		})
	}
}
