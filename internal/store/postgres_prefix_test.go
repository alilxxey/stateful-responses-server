package store

import "testing"

// TestBlobKindMetricMatchesObsVocabulary pins blobKindMetric's two outputs
// against literal strings, not against the obs.BlobKind* symbols it returns:
// a rename in internal/obs that silently changed one of those values, or a
// PutPrefixBlob edit that started calling this with a third BlobKind that
// falls through to "delta" by accident, both fail here rather than only
// showing up as a metric label an operator did not expect.
func TestBlobKindMetricMatchesObsVocabulary(t *testing.T) {
	if got := blobKindMetric(BlobSnapshot); got != "snapshot" {
		t.Fatalf("blobKindMetric(BlobSnapshot) = %q, want %q", got, "snapshot")
	}
	if got := blobKindMetric(BlobDelta); got != "delta" {
		t.Fatalf("blobKindMetric(BlobDelta) = %q, want %q", got, "delta")
	}
}
