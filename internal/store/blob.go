package store

import (
	"bytes"

	"github.com/klauspost/compress/zstd"
)

// Prefix blobs hold the exact rendered messages bytes that went upstream, so a
// follow-up turn is a concatenation rather than a re-render. They compress well
// and are read on the hot path, hence one shared encoder and decoder.
var (
	blobEncoder, _ = zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedDefault),
		zstd.WithEncoderConcurrency(1),
	)
	blobDecoder, _ = zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(0),
	)
)

// zstdFrameMagic is the four-byte frame header every zstd frame begins with
// (RFC 8878). DecompressBlob sniffs it rather than trusting a caller-supplied
// mode, so a store holding blobs written under different compression
// settings - the ordinary result of an operator changing SRS_STORE_
// COMPRESSION on a deployment that already has data - reads both shapes
// correctly with no schema column recording which one any given row used.
var zstdFrameMagic = []byte{0x28, 0xB5, 0x2F, 0xFD}

// CompressBlob appends the compressed form of src to dst, or src itself
// unchanged when compress is false.
func CompressBlob(compress bool, dst, src []byte) []byte {
	if !compress {
		return append(dst, src...)
	}
	return blobEncoder.EncodeAll(src, dst)
}

// DecompressBlob appends the decompressed form of src to dst. src not
// carrying the zstd frame magic is passed through unchanged rather than fed
// to the decoder, which would otherwise fail it outright: see CompressBlob's
// own doc comment for why a store can hold both shapes at once.
func DecompressBlob(dst, src []byte) ([]byte, error) {
	if !bytes.HasPrefix(src, zstdFrameMagic) {
		return append(dst, src...), nil
	}
	return blobDecoder.DecodeAll(src, dst)
}
