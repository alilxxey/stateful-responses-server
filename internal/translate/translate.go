// Package translate converts between the Responses API and /v1/chat/completions.
//
// Everything here is a pure function: a Responses request plus its replayed
// history becomes a /v1/chat/completions request, and an upstream chunk becomes a
// sequence of Responses events. Nothing in this package performs IO, reads the
// clock or touches the store, which is what makes the translation testable
// against recorded fixtures and reproducible byte for byte.
//
// Byte-for-byte reproducibility is the reason this boundary exists at all: the
// rendered message array is stored as a prefix blob and reused on the next turn,
// so a rendering that varies between two runs of the same input silently costs
// an upstream prefix-cache hit.
//
// # Layering
//
// internal/reasoning is this package's only production import among this
// module's own internal packages: it stays a leaf, and must never import
// internal/api, internal/store or internal/obs. internal/ids is not
// imported at all — the id prefixes and length ceiling this package mints
// under (see accumulator.go's reasoningItemPrefix and toolCallIDMaxLen) are
// copied literals, pinned against internal/ids's own constants only from
// this package's own tests, so a caller assembling AccumulatorOptions is
// still free to pass ids.Mint in without this package depending on the
// package that defines it.
//
// This package raises no metrics and owns no counters of its own: every
// drift it detects is reported through a caller-supplied callback instead,
// so the caller decides what "drift" means for its own metrics rather than
// this package hardcoding an opinion about it. That surface spans both
// directions translation runs in, not only rendering: RenderOptions'
// OnUnknownRole, OnUnknownItem and OnUnknownCallID report an unrecognised
// role, an item kind this layer does not model, and a function_call_output
// answering no open call, while ParseOptions' OnUnknownType reports the
// same "item kind not modelled" drift on the way IN, decoding a Responses
// request's own input field (see input.go). AccumulatorOptions' OnChunkCPU
// is not part of this family — it reports timing, not drift — but is named
// here too so this paragraph enumerates every callback the package exposes,
// not just the rendering ones.
package translate
