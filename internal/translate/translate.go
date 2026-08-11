// Package translate converts between the Responses API and chat.completions.
//
// Everything here is a pure function: a Responses request plus its replayed
// history becomes a chat.completions request, and an upstream chunk becomes a
// sequence of Responses events. Nothing in this package performs IO, reads the
// clock or touches the store, which is what makes the translation testable
// against recorded fixtures and reproducible byte for byte.
//
// Byte-for-byte reproducibility is the reason this boundary exists at all: the
// rendered message array is stored as a prefix blob and reused on the next turn,
// so a rendering that varies between two runs of the same input silently costs
// an upstream prefix-cache hit.
package translate
