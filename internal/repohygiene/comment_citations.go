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
	"strings"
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
// carried-forward list, a brief, a plan, a milestone, or a changelog of
// what the code used to do) rather than to the reason the code is the way
// it is. This repository ships as open source; a reader who did not sit
// through the work that produced a change has no task tracker, no review
// thread, no milestone document and no prior version of the file to
// resolve such a reference against, so a comment that leans on one is
// making a claim that reader cannot check.
//
// Every pattern is anchored on a number, a fixed multi-word phrase, or (for
// "used to") a specific verb this codebase's own history shows is never
// used any other way, specifically so it does not fire on the same words
// used in their ordinary technical sense: a critical section, a background
// task, a round trip, the plan for a query, a brief pause, a handle used to
// check something, are all untouched by these, because none of them pairs
// the word with what actually makes the citations these patterns exist to
// catch a citation - a specific, otherwise-meaningless number, or one of a
// handful of fixed phrases or verbs this codebase's own history shows are
// never used any other way.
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
	// The numbered form above requires a digit; a maintainer just as often
	// drops the number ("a fix round found this rule broken") while still
	// pointing at the same unresolvable process artefact, so this is
	// listed separately rather than making the digit optional on the
	// pattern above, which would also swallow an ordinary sentence like
	// "the plan for this fix round trip".
	{regexp.MustCompile(`(?i)\bfix[\s-]+round\b`), "an un-numbered fix-round reference (e.g. \"a fix round found this\")"},
	{regexp.MustCompile(`(?i)\bcarried[- ]forward\b`), "a reference to a carried-forward item list"},
	{regexp.MustCompile(`(?i)\b(the|this)\s+brief\b`), "a reference to a task brief"},
	// "this file's brief"/"the handler's own brief" names the same
	// artefact through a possessive rather than the bare article form
	// above; \w+'s is deliberately narrow (one word plus 's) so it does
	// not also match an unrelated sentence that happens to contain both
	// an apostrophe-s word and, much later, the word "brief".
	{regexp.MustCompile(`(?i)\b\w+'s\s+(?:own\s+)?brief\b`), "a possessive reference to a task brief (e.g. \"this file's brief\")"},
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
	// "used to VERB" is a changelog in miniature - "X used to panic" states
	// what the code no longer does instead of what it does now, and a
	// reader with no prior revision of the file cannot check the claim
	// either way. The verb list is a closed set anchored on how this
	// codebase's own history actually phrases it (panic, fall through, let
	// two things disagree, ...), deliberately excluding the ordinary
	// technical sense of "used to" as a reduced relative clause ("the
	// handle used to check X", "an array used to test Y") that a blanket
	// "\bused to\b" pattern would also catch; (?:\w+\s+)? allows exactly
	// one adverb between "to" and the verb ("used to also match").
	{regexp.MustCompile(`(?i)\bused to (?:\w+\s+)?(?:panic|fall|call|let|do|be|survive|raise|deadlock|receive|ignore|match|hang|block|throw|work|return|require|treat|close)\b`), "changelog framing (\"X used to panic/fall/let/...\") describing what the code no longer does instead of what it does now"},
	// This project's own planning milestones (M1, M2, ...) name a document
	// that never ships with the module; a standing fact about the current
	// build ("mandatory", "deliberately out of scope") needs no milestone
	// qualifier to remain true, and a reader outside the work that produced
	// a change has no way to look the milestone document up at all.
	{regexp.MustCompile(`\bM[1-9][0-9]?\b`), "a milestone identifier (e.g. \"M1\", \"M2\") naming a planning document that does not ship"},
}

// skipDirNames are walked over entirely: sqlcgen is generated from SQL
// comments this repository does control, but regenerating it is not how a
// violation there would ever be fixed, and .git is never source.
var skipDirNames = map[string]bool{
	".git":    true,
	"sqlcgen": true,
	"vendor":  true,
	// A build cache placed inside the working tree holds third-party
	// dependency source, which this repository neither ships nor controls.
	// A CI runner that sets GOMODCACHE under the checkout puts tens of
	// thousands of foreign .go files in this walk's path: every comment in
	// every dependency then gets judged by rules written for this
	// repository's own prose, and the walk itself takes long enough to
	// exhaust a test timeout.
	".cache": true,
}

// beFormBeforeUsedTo matches a form of "to be" immediately preceding
// "used to", which is what separates the two senses of the phrase. A
// changelog states what a subject no longer does - "the walk used to
// descend into the cache" - while ordinary technical prose states what a
// thing serves for: "the handle IS used to check X", "a key that CAN BE
// used to match Y". Only the first is a claim a reader cannot verify
// without a prior revision, so only the first is a violation. Go's
// regexp has no lookbehind, so the distinction is drawn here instead of
// inside the pattern that found the match.
var beFormBeforeUsedTo = regexp.MustCompile(`(?i)\b(?:is|are|was|were|be|been|being|s)\s+$`)

// isPurposeSenseUsedTo reports whether the match starting at off is the
// "serves for" sense rather than changelog framing. It looks only at the
// text immediately before the match, so a wrapped comment is judged the
// same as a single-line one.
func isPurposeSenseUsedTo(full string, off int) bool {
	if off < 0 || off > len(full) {
		return false
	}
	if !strings.HasPrefix(strings.ToLower(full[off:]), "used to") {
		return false
	}
	start := off - 24
	if start < 0 {
		start = 0
	}
	return beFormBeforeUsedTo.MatchString(full[start:off])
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

// scanTree walks every .go file under root and returns every violation of
// citationPatterns found in a comment, skipping skipDir entirely (both
// comment_citations.go and comment_citations_test.go live there and
// necessarily name the very phrases these patterns match, as examples
// rather than as citations of an external development artefact) and
// swallowing a per-file parse error rather than failing the whole walk, so
// one file that stops parsing does not hide every other file's violations
// behind an aborted run.
//
// This is the checker's one real implementation, called both by
// TestNoProcessCitationsInComments against the module itself and by
// TestCitationPatternsCatchTheirOwnNamedShapes against a throwaway fixture
// tree: a checker whose only proof of working is the module it already
// happens to be clean against would pass just as well with an empty
// patterns list or a walk that visits nothing, which is exactly the defect
// this split exists to make structurally impossible to reintroduce
// unnoticed.
func scanTree(root, skipDir string) ([]violation, error) {
	var violations []violation
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if skipDirNames[d.Name()] {
				return filepath.SkipDir
			}
			if skipDir != "" && path == skipDir {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}

		fset := token.NewFileSet()
		astFile, perr := parser.ParseFile(fset, path, nil, parser.ParseComments)
		if perr != nil {
			return nil //nolint:nilerr // deliberate: an unparseable file is a compile error elsewhere, not this walk's concern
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
					if isPurposeSenseUsedTo(full, loc[0]) {
						continue
					}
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
	return violations, err
}
