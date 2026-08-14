package repohygiene

import (
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// moduleRoot locates the directory holding this module's own go.mod by
// walking up from this test file's own path, which - unlike the process's
// working directory - is fixed at compile time and correct regardless of
// which directory `go test` happens to be invoked from.
func moduleRoot(t *testing.T) string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("repohygiene: runtime.Caller(0) failed; cannot locate this test file's own path")
	}
	dir := filepath.Dir(thisFile)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("repohygiene: walked up from %s to filesystem root without finding go.mod", thisFile)
		}
		dir = parent
	}
}

// thisDir is this test file's own directory, passed to scanTree as the
// directory to skip entirely: both files in this package legitimately name
// every one of citationPatterns' target phrases, as the examples that
// justify each pattern rather than as citations of an external development
// artefact, and scanning them against their own rules would be exactly the
// same false positive nolintlint's own source has to exempt itself from.
func thisDir(t *testing.T) string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("repohygiene: runtime.Caller(0) failed; cannot locate this test file's own path")
	}
	return filepath.Dir(thisFile)
}

func formatViolations(violations []violation) string {
	sort.Slice(violations, func(i, j int) bool {
		if violations[i].pos.Filename != violations[j].pos.Filename {
			return violations[i].pos.Filename < violations[j].pos.Filename
		}
		return violations[i].pos.Line < violations[j].pos.Line
	})

	var b strings.Builder
	b.WriteString("comments below cite the process that produced a change (a task, a review's own numbering, a fix round, a brief, a plan, a milestone) rather than the reason the code is the way it is.\n")
	b.WriteString("this repository ships as open source: a reader outside the work that produced a change has no brief, plan, review thread, milestone document or development session to resolve such a reference against, so a comment naming one states a claim that reader cannot check.\n")
	b.WriteString("rewrite each one to explain why the code is the way it is, on its own terms.\n\n")
	for _, v := range violations {
		b.WriteString(v.pos.String())
		b.WriteString(": ")
		b.WriteString(v.pattern.sample)
		b.WriteString(": ")
		b.WriteString(v.text)
		b.WriteString("\n")
	}
	return b.String()
}

// TestNoProcessCitationsInComments walks every .go file in the module and
// fails if any comment matches citationPatterns. This exists because
// restating the rule in prose repeatedly did not hold: it was violated,
// fixed, and violated again by new code across several packages, each
// time invisibly to whoever wrote the new comment, since nothing before
// this test ever re-read it back.
func TestNoProcessCitationsInComments(t *testing.T) {
	root := moduleRoot(t)

	violations, err := scanTree(root, thisDir(t))
	if err != nil {
		t.Fatalf("repohygiene: walk %s: %v", root, err)
	}
	if len(violations) == 0 {
		return
	}
	t.Fatal(formatViolations(violations))
}

// citationFixtures pairs each entry of citationPatterns with a short,
// synthetic comment written specifically to trigger that one pattern and
// nothing else about the module - a sentence this package has never seen
// and never will, so a match here can only be the pattern firing on
// purpose, not an accident of the tracked tree's own current content.
// Order matches citationPatterns exactly, one line per pattern, so a
// maintainer adding a pattern without adding its fixture line notices
// immediately from the length mismatch this test checks first.
var citationFixtures = []string{
	"Critical 2 still needs a second look here.",
	"NEW CRITICAL A changes the picture entirely.",
	"the CRITICAL path through here is untested.",
	"finding 7 is the one this guards against.",
	"the same finding also applies one level up.",
	"fix round 3 is what closed this off.",
	"a fix round is what closed this off.",
	"carried-forward debt from an earlier pass lives here.",
	"the brief for this file covers the shape below.",
	"this handler's own brief explains the ordering here.",
	"the plan calls for exactly this layout.",
	"this task is why the field exists at all.",
	"task 42 is why the field exists at all.",
	"a review finding is what named this gap.",
	"this review is why the guard exists.",
	"the reviewer flagged the missing bound here.",
	"see the changelog for how this evolved.",
	"an earlier version of this file did it differently.",
	"this fix is why the guard is placed here.",
	"the loop used to deadlock under load.",
	"mandatory behaviour was fixed by M7 for this build.",
}

// TestCitationPatternsCatchTheirOwnNamedShapes is the positive control
// TestNoProcessCitationsInComments never had: a checker proven only against
// a tree that already happens to be clean of every violation it claims to
// catch is indistinguishable, from its own output, whether its patterns
// still work or whether citationPatterns was emptied by mistake - `go test`
// prints "ok" either way. Running scanTree over a throwaway fixture tree
// built specifically to trip every pattern once closes that gap: emptying
// citationPatterns, breaking the file walk (skipDirNames swallowing every
// directory, or the .go suffix check inverted), or narrowing any one
// pattern back to the shape it used to miss all fail HERE, on a fixture
// this test built itself, rather than depending on the tracked tree
// happening to contain a live violation to catch.
func TestCitationPatternsCatchTheirOwnNamedShapes(t *testing.T) {
	if len(citationFixtures) != len(citationPatterns) {
		t.Fatalf("citationFixtures has %d entries, citationPatterns has %d: keep one fixture line per pattern, in the same order",
			len(citationFixtures), len(citationPatterns))
	}

	dir := t.TempDir()
	var b strings.Builder
	b.WriteString("// Package fixture exists only to trip every citationPatterns entry once.\n")
	b.WriteString("package fixture\n\n")
	for i, line := range citationFixtures {
		n := strconv.Itoa(i)
		b.WriteString("// fixtureCase" + n + " - " + line + "\n")
		b.WriteString("var fixtureCase" + n + " = " + n + "\n\n")
	}
	if err := os.WriteFile(filepath.Join(dir, "fixture.go"), []byte(b.String()), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	violations, err := scanTree(dir, "")
	if err != nil {
		t.Fatalf("scanTree(fixture dir): %v", err)
	}

	matchedPattern := make([]bool, len(citationPatterns))
	for _, v := range violations {
		for i, p := range citationPatterns {
			if p.sample == v.pattern.sample {
				matchedPattern[i] = true
			}
		}
	}
	for i, matched := range matchedPattern {
		if !matched {
			t.Errorf("citationPatterns[%d] (%s) never matched its own fixture line %q: either the pattern regressed or scanTree's walk did",
				i, citationPatterns[i].sample, citationFixtures[i])
		}
	}
}

// TestScanTreeSkipsOnlyItsOwnDirectoryNotEverything proves scanTree's skip
// parameter excludes exactly the one directory named, not - as an empty
// string comparison or a always-true predicate would - every directory it
// is asked to walk. A scanTree that skipped everything would report zero
// violations against any fixture tree, the same output a genuinely clean
// tree produces, which is precisely the "checker cannot fail" shape this
// whole file exists to rule out.
func TestScanTreeSkipsOnlyItsOwnDirectoryNotEverything(t *testing.T) {
	dir := t.TempDir()
	content := "// Package fixture cites the plan directly.\npackage fixture\n\n// the plan says so.\nvar x = 1\n"
	if err := os.WriteFile(filepath.Join(dir, "fixture.go"), []byte(content), 0o644); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	violations, err := scanTree(dir, filepath.Join(dir, "some-other-directory-entirely"))
	if err != nil {
		t.Fatalf("scanTree: %v", err)
	}
	if len(violations) == 0 {
		t.Fatal("scanTree(dir, unrelated skipDir) found no violations: a skipDir that does not match dir itself must not suppress dir's own contents")
	}

	violations, err = scanTree(dir, dir)
	if err != nil {
		t.Fatalf("scanTree: %v", err)
	}
	if len(violations) != 0 {
		t.Fatalf("scanTree(dir, dir) found %d violations, want 0: skipDir naming dir itself must exclude it", len(violations))
	}
}
