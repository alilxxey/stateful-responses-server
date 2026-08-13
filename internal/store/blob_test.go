package store_test

import (
	"bytes"
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/store"
)

// TestCompressBlobFalseSkipsCompression pins the compress=false path: the
// output must be the raw input, not zstd-framed, so an operator setting
// SRS_STORE_COMPRESSION=none gets a real, observable effect rather than the
// knob doing nothing while the chart claims otherwise.
func TestCompressBlobFalseSkipsCompression(t *testing.T) {
	raw := []byte("the exact rendered messages bytes that went upstream")

	got := store.CompressBlob(false, nil, raw)

	if !bytes.Equal(got, raw) {
		t.Fatalf("CompressBlob(false, ...) = %q, want the raw input unchanged", got)
	}
	if bytes.HasPrefix(got, []byte{0x28, 0xB5, 0x2F, 0xFD}) {
		t.Fatalf("CompressBlob(false, ...) produced zstd-framed output %x, want no compression at all", got)
	}
}

// TestCompressBlobTrueProducesZstdFrame pins the compress=true path against
// a regression that silently stops compressing: the output must actually
// carry the zstd frame magic and must round-trip through DecompressBlob.
func TestCompressBlobTrueProducesZstdFrame(t *testing.T) {
	raw := bytes.Repeat([]byte("repeat this to make compression actually shrink it "), 64)

	got := store.CompressBlob(true, nil, raw)

	if !bytes.HasPrefix(got, []byte{0x28, 0xB5, 0x2F, 0xFD}) {
		t.Fatalf("CompressBlob(true, ...) did not produce a zstd-framed output")
	}
	if len(got) >= len(raw) {
		t.Fatalf("CompressBlob(true, ...) produced %d bytes from %d raw, want real compression on repetitive input", len(got), len(raw))
	}

	back, err := store.DecompressBlob(nil, got)
	if err != nil {
		t.Fatalf("DecompressBlob: %v", err)
	}
	if !bytes.Equal(back, raw) {
		t.Fatalf("DecompressBlob(CompressBlob(true, raw)) round-trip mismatch")
	}
}

// TestDecompressBlobReadsUncompressedBlobs is the read side of the
// compression toggle: a store holding blobs written under
// SRS_STORE_COMPRESSION=none - the ordinary result of an operator flipping
// the setting on a deployment that already has data - must still read those
// rows back correctly, with no schema column recording which mode any given
// row used.
func TestDecompressBlobReadsUncompressedBlobs(t *testing.T) {
	raw := []byte("written while compression was off")
	stored := store.CompressBlob(false, nil, raw)

	back, err := store.DecompressBlob(nil, stored)
	if err != nil {
		t.Fatalf("DecompressBlob(uncompressed): %v", err)
	}
	if !bytes.Equal(back, raw) {
		t.Fatalf("DecompressBlob(uncompressed) = %q, want %q", back, raw)
	}
}

// TestDecompressBlobHandlesMixedCompressionInOneStore proves both shapes
// are distinguished by content, not by any out-of-band flag: a store that
// held compressed blobs before an operator set SRS_STORE_COMPRESSION=none,
// and now holds both, must read every row back correctly regardless of
// which mode wrote it.
func TestDecompressBlobHandlesMixedCompressionInOneStore(t *testing.T) {
	compressedSrc := []byte("this one was written under zstd")
	uncompressedSrc := []byte("this one was written under none")

	compressed := store.CompressBlob(true, nil, compressedSrc)
	uncompressed := store.CompressBlob(false, nil, uncompressedSrc)

	gotCompressed, err := store.DecompressBlob(nil, compressed)
	if err != nil {
		t.Fatalf("DecompressBlob(compressed): %v", err)
	}
	if !bytes.Equal(gotCompressed, compressedSrc) {
		t.Fatalf("DecompressBlob(compressed) = %q, want %q", gotCompressed, compressedSrc)
	}

	gotUncompressed, err := store.DecompressBlob(nil, uncompressed)
	if err != nil {
		t.Fatalf("DecompressBlob(uncompressed): %v", err)
	}
	if !bytes.Equal(gotUncompressed, uncompressedSrc) {
		t.Fatalf("DecompressBlob(uncompressed) = %q, want %q", gotUncompressed, uncompressedSrc)
	}
}
