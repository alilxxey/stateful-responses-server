package store

import "github.com/klauspost/compress/zstd"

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

// CompressBlob appends the compressed form of src to dst.
func CompressBlob(dst, src []byte) []byte {
	return blobEncoder.EncodeAll(src, dst)
}

// DecompressBlob appends the decompressed form of src to dst.
func DecompressBlob(dst, src []byte) ([]byte, error) {
	return blobDecoder.DecodeAll(src, dst)
}
