// Package acceptance drives the compiled stateful-responses-server binary as
// a real operating-system process and, from the client suites that build on
// top of this file's own harness, against real OpenAI-compatible SDK clients
// running as external processes of their own. That combination needs three
// things an ordinary unit test run must never be forced to have on hand: a
// binary already built at SRS_ACCEPTANCE_BINARY (or the default build output
// path), a Python interpreter, and a Node runtime. Every other file in this
// package therefore carries the acceptance build tag, so a checkout with
// none of those three still builds and tests cleanly - this file is the one
// exception, left untagged on purpose, so this explanation and the package
// it documents are readable without opting into any of what the tag gates.
package acceptance
