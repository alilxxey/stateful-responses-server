// Command fakeupstream serves internal/fakeupstream's scripted
// /v1/chat/completions behaviour as a standalone process, so the same eight
// scenarios can be pointed at from outside a Go program - by hand with
// curl, or from a real OpenAI-compatible client in any language - rather
// than only from inside a Go test binary. Scenario selection works exactly
// as it does in-process: the caller's own request body names the model it
// wants (e.g. "fake-truncate"), and internal/fakeupstream.Server routes on
// that field the same way whether it is embedded or served over a real
// socket like this.
//
// This binary is deliberately not what an automated acceptance suite talks
// to. That suite runs internal/fakeupstream.Default() directly on an
// in-process httptest.Server instead, specifically so its Go side keeps
// direct access to what the fake actually received - Requests(),
// RequestCount(), LastRequest() - while an external SDK client asserts
// only on what it itself saw over the wire. Serving that same
// recorded-request data over HTTP from this binary too would be a second
// way to answer the question the in-process suite already answers, which
// this module does not do; this binary is for a person driving scenarios
// by hand, not for another suite to introspect.
//
// What that leaves out of reach from outside this process:
//   - Requests, RequestCount, LastRequest: no recorded-request data is
//     served over HTTP here, for the reason above.
//   - Register: this binary always serves exactly Default's eight fixed
//     scenarios; there is no way to add a new one or replace an existing
//     one without changing internal/fakeupstream itself.
//   - Timing.Release: a Go channel has no representation a process outside
//     this binary could ever construct or close, so a hold released by an
//     external signal cannot be scripted through this binary from another
//     language. This costs nothing today, since none of Default's eight
//     scenarios set a Timing at all.
//
// What is exposed despite that boundary: POST /reset, which calls
// Server.Reset directly - rewinding every scenario's progression back to
// its own first Step and clearing the recorded request log. Without it, a
// multi-step scenario (fake-tools, fake-flaky, fake-unavailable) that has
// already advanced past its first call keeps answering from its final,
// repeating step for the rest of this process's life: a second manual
// walkthrough against the same long-lived instance would silently see the
// wrong step, with no error, until the process was restarted. This is not
// a way to inspect anything this binary otherwise keeps out of reach; it
// is the one capability the in-process fake already has - resetting
// itself - given a cross-process form, because leaving it out would
// actively mislead the exact long-running, driven-by-hand use this binary
// exists for.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
)

// newServer builds the *http.Server this binary exposes: fakeupstream's
// eight scripted models behind a mux that also carries /reset.
//
// ReadHeaderTimeout and IdleTimeout match the policy the main server binary
// in this module already sets deliberately for its own public-facing
// server (see cmd/server/main.go): a bounded time to finish sending
// headers, and a bounded idle keep-alive so a connection nobody is using
// doesn't sit open forever on a process meant to be left running by hand.
// No WriteTimeout, for the same reason that server omits one on its public
// side: it applies to the whole response and would cut off a scenario's
// stream - including a Timing-scripted hold, were one ever registered here
// - before it finishes, which is the opposite of what this binary exists
// to let a caller script.
func newServer() *http.Server {
	fake := fakeupstream.Default()

	mux := http.NewServeMux()
	mux.HandleFunc("/reset", resetHandler(fake))
	mux.Handle("/", fake)

	return &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
}

// resetHandler rewinds fake back to its freshly-registered state on every
// POST: see this package's own doc comment for why this one capability of
// the in-process fake is re-exposed across the process boundary and the
// others are not.
func resetHandler(fake *fakeupstream.Server) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		fake.Reset()
		w.WriteHeader(http.StatusNoContent)
	}
}

// serve runs newServer() against an already-bound ln until either the
// server itself reports an error or ctx ends, and reports which as a
// process exit code: a genuine Serve error (a listener that failed out
// from under it, not a deliberate shutdown) is 1, ctx ending is a graceful
// shutdown, 0. Taking ln rather than an address, and stderr/logger rather
// than the process's own os.Stderr/log.Default, is what lets a test drive
// every one of those outcomes directly - including closing ln itself to
// force the exact non-ErrServerClosed error path a real run would only
// reach from a genuine failure - without touching global state or ending
// the test binary.
func serve(ctx context.Context, ln net.Listener, stderr io.Writer, logger *log.Logger) int {
	// Logged from the listener, not the original address string: an address
	// of ":0" (the shape a caller uses to ask the OS for any free port) only
	// reveals the actual bound port here.
	logger.Printf("fakeupstream listening on %s", ln.Addr())

	srv := newServer()
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	select {
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			_, _ = fmt.Fprintf(stderr, "fakeupstream: serve: %v\n", err)
			return 1
		}
		return 0
	case <-ctx.Done():
		_ = srv.Close()
		<-serveErr
		return 0
	}
}

// run parses args, binds the requested address and serves until ctx ends,
// returning the process exit code rather than calling os.Exit itself so a
// test can drive every path - a bad flag, a listen failure, everything
// serve itself covers - without ending the test binary.
func run(ctx context.Context, args []string, stderr io.Writer, logger *log.Logger) int {
	fs := flag.NewFlagSet("fakeupstream", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", ":8091", "address to listen on")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	var listenConfig net.ListenConfig
	ln, err := listenConfig.Listen(ctx, "tcp", *addr)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "fakeupstream: listen %s: %v\n", *addr, err)
		return 1
	}

	return serve(ctx, ln, stderr, logger)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	// stop is called explicitly rather than deferred: os.Exit below never
	// lets a deferred call run, and leaving that as a bare defer here would
	// silently stop restoring the default signal behaviour on every exit.
	code := run(ctx, os.Args[1:], os.Stderr, log.New(os.Stdout, "", log.LstdFlags))
	stop()
	os.Exit(code)
}
