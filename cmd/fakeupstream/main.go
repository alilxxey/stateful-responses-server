// Command fakeupstream serves internal/fakeupstream's scripted
// chat.completions behavior as a standalone process, so the same eight
// scenarios can be pointed at from outside a Go program - by hand with
// curl, or from a real OpenAI-compatible client in any language - rather
// than only from inside a Go test binary. Scenario selection works exactly
// as it does in-process: the caller's own request body names the model it
// wants (e.g. "fake-truncate"), and internal/fakeupstream.Server routes on
// that field the same way whether it is embedded or served over a real
// socket like this.
//
// One thing does not carry over: Timing.Release is a Go channel, which has
// no representation a process outside this binary could ever construct or
// close, so a hold-until-externally-released scenario cannot be scripted
// through this binary from another language. This is not a gap in
// practice - Default's eight registered scenarios never set a Timing at
// all - but it is the one place this binary's surface is smaller than the
// package it wraps, and would need a different release mechanism (an
// out-of-band signal, or simply the existing nil-Release fallback of
// holding until the caller's own connection ends) if a future scenario
// ever needed one.
package main

import (
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
)

// newServer builds the *http.Server this binary exposes. ReadHeaderTimeout
// bounds how long a connection may take to send its request line and
// headers before the server drops it, the same defense every other server
// in this module applies against a peer that opens a connection and then
// never finishes it.
func newServer() *http.Server {
	return &http.Server{
		Handler:           fakeupstream.Default(),
		ReadHeaderTimeout: 5 * time.Second,
	}
}

func main() {
	addr := flag.String("addr", ":8091", "address to listen on")
	flag.Parse()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("fakeupstream: listen %s: %v", *addr, err)
	}

	// Logged from the listener, not the flag: an "addr" of ":0" (the shape a
	// caller uses to ask the OS for any free port) only reveals the actual
	// bound port here.
	log.Printf("fakeupstream listening on %s", ln.Addr())

	if err := newServer().Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("fakeupstream: serve: %v", err)
	}
}
