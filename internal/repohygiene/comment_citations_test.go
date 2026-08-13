// Package repohygiene enforces conventions that apply across the whole
// module rather than to one package's own behaviour, and are therefore
// impossible to catch from inside any single package's own test suite.
package repohygiene

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"testing"
)

// citationPattern names one forbidden shape and explains, in its own
// words, why that specific shape is what gets flagged - the message a
// failure prints is built from this, not a generic "citation found".
type citationPattern struct {
	re     *regexp.Regexp
	sample string // shown in a failure so a maintainer sees a concrete match, not just a name
}

// citationPatterns are the shapes a source comment in this repository may
// never take: a reference to the process that produced a change (a task
// number, a review's own severity/finding numbering, a fix round, a
// carried-forward list, a brief, a plan, or a changelog of what the code
// used to do) rather than to the reason the code is the way it is. This
// repository ships as open source; a reader who did not sit through the
// work that produced a change has no task tracker, no review thread and no
// prior version of the file to resolve such a reference against, so a
// comment that leans on one is making a claim that reader cannot check.
//
// Every pattern is anchored on a number or a fixed multi-word phrase
// specifically so it does not fire on the same words used in their
// ordinary technical sense: a critical section, a background task, a
// round trip, the plan for a query, a brief pause are all untouched by
// these, because none of them pairs the word with what actually makes the
// citations these patterns exist to catch a citation - a specific,
// otherwise-meaningless number, or one of a handful of fixed phrases this
// codebase's own history shows are never used any other way.
var citationPatterns = []citationPattern{
	// [\s-]+ rather than \s+: this codebase spells the same citation both
	// "fix round 1" and "fix-round-1" depending on which comment wrote it,
	// and a hyphenated form is exactly as unresolvable to an outside
	// reader as a spaced one.
	{regexp.MustCompile(`(?i)\b(critical|important|minor)[\s-]+[0-9]+[a-z]?\b`), "a review's own severity-and-number label (e.g. \"Critical 2\", \"Important 4a\")"},
	// Case-sensitive and requires the severity word itself in full caps,
	// unlike the digit form above: an all-caps label followed by a single
	// capital letter ("NEW CRITICAL A") is how this codebase spells a
	// lettered finding sub-id, but the same shape in ordinary lower-case
	// prose ("a critical a priori assumption") is common English and must
	// not be flagged.
	{regexp.MustCompile(`\b(NEW\s+)?(CRITICAL|IMPORTANT|MINOR)\s+[A-Z]\b`), "a review's own lettered severity tag (e.g. \"NEW CRITICAL A\")"},
	// A bare, full-caps severity word with no number or letter after it at
	// all ("the CRITICAL fix") is still naming a review's own
	// classification, just without restating which one; case-sensitive for
	// the same reason as the lettered pattern above, since ordinary prose
	// never renders "critical"/"important"/"minor" in shout-case.
	{regexp.MustCompile(`\b(the|a|this)\s+(CRITICAL|IMPORTANT|MINOR)\b`), "a bare, unnumbered review severity tag in shout-case (e.g. \"the CRITICAL fix\")"},
	{regexp.MustCompile(`(?i)\bfinding[\s-]+\d+\b`), "a review's own finding number (e.g. \"finding 7\")"},
	{regexp.MustCompile(`(?i)\b(the\s+same|this|that)\s+finding\b`), "a back-reference to an unnamed review finding"},
	{regexp.MustCompile(`(?i)\b(fix[\s-]+)?round[\s-]+\d+\b`), "a fix-round label (e.g. \"round 1\", \"fix round 2\", \"fix-round-1\")"},
	{regexp.MustCompile(`(?i)\bcarried[- ]forward\b`), "a reference to a carried-forward item list"},
	{regexp.MustCompile(`(?i)\b(the|this)\s+brief\b`), "a reference to a task brief"},
	{regexp.MustCompile(`(?i)\bthe\s+plan\b`), "a reference to a development plan document"},
	{regexp.MustCompile(`(?i)\bthis\s+task\b`), "a reference to \"this task\""},
	{regexp.MustCompile(`(?i)\btask\s+\d+\b`), "a reference to a numbered task (e.g. \"Task 18\")"},
	{regexp.MustCompile(`(?i)\breview\s+finding\b`), "a reference to a review finding"},
	{regexp.MustCompile(`(?i)\b(this|the)\s+review\b`), "a reference to \"this review\"/\"the review\""},
	{regexp.MustCompile(`(?i)\bthe\s+reviewer\b`), "a reference to \"the reviewer\""},
	{regexp.MustCompile(`(?i)\bchangelog\b`), "a changelog-style reference to what the code used to do"},
	// "an/the earlier|prior|previous version (of|this)" is a changelog
	// entry in prose form - "before: X, after: Y" - even without the word
	// "changelog" itself; this is the shape that slipped past the digit-
	// and phrase-anchored patterns above the most often in practice.
	{regexp.MustCompile(`(?i)\b(a|an|the)\s+(earlier|prior|previous)\s+version\b`), "changelog framing (\"an earlier version of this ... did X\")"},
	// "this fix"/"the fix" names the change itself as the thing a comment is
	// oriented around ("before this fix", "unaffected by this fix", "an
	// earlier round of this fix") rather than the property the code holds
	// now: a reader with no earlier state of this file to compare against
	// has nothing to resolve "the fix" to. This slipped past every pattern
	// above once already - none of them is anchored on the word "fix"
	// itself - which is why it is listed separately rather than folded into
	// the round-N pattern that only catches a NUMBERED fix round.
	{regexp.MustCompile(`(?i)\b(this|the)\s+fix\b`), "a self-referential mention of \"this fix\"/\"the fix\" in place of stating what is true now and why"},
}

// skipDirNames are walked over entirely: sqlcgen is generated from SQL
// comments this repository does control, but regenerating it is not how a
// violation there would ever be fixed, and .git is never source.
var skipDirNames = map[string]bool{
	".git":    true,
	"sqlcgen": true,
	"vendor":  true,
}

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

// positionAtOffset approximates the source position of offset within full,
// cg.Text()'s own output for cg: counting newlines up to offset and adding
// that to the group's own starting line is not exact - Text() can insert
// or drop a blank line relative to the raw source in a few edge cases -
// but it is close enough to point a maintainer at the right paragraph
// without re-implementing Text()'s own line accounting.
func positionAtOffset(fset *token.FileSet, cg *ast.CommentGroup, full string, offset int) token.Position {
	pos := fset.Position(cg.Pos())
	pos.Line += strings.Count(full[:offset], "\n")
	return pos
}

// snippetAround trims full down to a short window around [start,end) so a
// failure message shows the matched phrase in its immediate context
// without dumping an entire multi-paragraph doc comment, and collapses
// any internal line breaks so the snippet prints on one line.
func snippetAround(full string, start, end int) string {
	const context = 60
	from := start - context
	if from < 0 {
		from = 0
	}
	to := end + context
	if to > len(full) {
		to = len(full)
	}
	return strings.Join(strings.Fields(full[from:to]), " ")
}

// violation is one comment that matched one pattern, kept sortable so a
// failure lists them in a stable, file-then-line order run to run.
type violation struct {
	pos     token.Position
	pattern citationPattern
	text    string
}

// TestNoProcessCitationsInComments walks every .go file in the module and
// fails if any comment matches citationPatterns. This exists because
// restating the rule in prose repeatedly did not hold: it was violated,
// fixed, and violated again by new code across several packages, each
// time invisibly to whoever wrote the new comment, since nothing before
// this test ever re-read it back.
func TestNoProcessCitationsInComments(t *testing.T) {
	root := moduleRoot(t)
	_, selfPath, _, _ := runtime.Caller(0)

	var violations []violation
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if skipDirNames[d.Name()] {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		// This file's own doc comments necessarily name the patterns they
		// define; scanning them against themselves would be exactly the
		// same false positive nolintlint's own source has to exempt
		// itself from.
		if path == selfPath {
			return nil
		}

		fset := token.NewFileSet()
		astFile, perr := parser.ParseFile(fset, path, nil, parser.ParseComments)
		if perr != nil {
			return nil //nolint:nilerr // deliberate: an unparseable file is a compile error elsewhere, not this test's concern
		}

		for _, cg := range astFile.Comments {
			// The whole group is joined into one string before matching,
			// not checked line by line: CommentGroup.Text() is what turns
			// "// blah blah. A\n// prior version of this ..." back into
			// prose a reader (or a regexp) reads as one sentence, since Go
			// wraps a long doc-comment sentence across several "//" lines
			// and a phrase this ban targets can start on one and finish on
			// the next. Go's \s already matches the newlines Text() leaves
			// between the original lines, so a pattern written to match
			// ordinary prose catches a wrapped instance for free.
			full := cg.Text()
			for _, pat := range citationPatterns {
				for _, loc := range pat.re.FindAllStringIndex(full, -1) {
					violations = append(violations, violation{
						pos:     positionAtOffset(fset, cg, full, loc[0]),
						pattern: pat,
						text:    strings.TrimSpace(snippetAround(full, loc[0], loc[1])),
					})
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("repohygiene: walk %s: %v", root, err)
	}

	if len(violations) == 0 {
		return
	}

	sort.Slice(violations, func(i, j int) bool {
		if violations[i].pos.Filename != violations[j].pos.Filename {
			return violations[i].pos.Filename < violations[j].pos.Filename
		}
		return violations[i].pos.Line < violations[j].pos.Line
	})

	var b strings.Builder
	b.WriteString("comments below cite the process that produced a change (a task, a review's own numbering, a fix round, a brief, a plan) rather than the reason the code is the way it is.\n")
	b.WriteString("this repository ships as open source: a reader outside the work that produced a change has no brief, plan, review thread or development session to resolve such a reference against, so a comment naming one states a claim that reader cannot check.\n")
	b.WriteString("rewrite each one to explain why the code is the way it is, on its own terms.\n\n")
	for _, v := range violations {
		b.WriteString(v.pos.String())
		b.WriteString(": ")
		b.WriteString(v.pattern.sample)
		b.WriteString(": ")
		b.WriteString(v.text)
		b.WriteString("\n")
	}
	t.Fatal(b.String())
}
