package main

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/config"
)

func TestNewPublicServerAppliesConfiguredRequestTimeout(t *testing.T) {
	cfg := &config.Config{APIAddr: ":0", RequestTimeout: 42 * time.Second}
	srv := newPublicServer(cfg, http.NotFoundHandler(), discardLog())

	if srv.ReadTimeout != 42*time.Second {
		t.Fatalf("ReadTimeout = %v, want the configured SRS_REQUEST_TIMEOUT of 42s", srv.ReadTimeout)
	}
}

// TestNewPublicServerHasNoWriteTimeout pins the deliberate absence: a
// WriteTimeout here would cut every SSE stream that outlives it, since it
// bounds the whole response rather than a single write. Per-frame deadlines
// are the emitter's job (internal/api's Emitter.WriteTimeout), not the
// server's.
func TestNewPublicServerHasNoWriteTimeout(t *testing.T) {
	cfg := &config.Config{APIAddr: ":0", RequestTimeout: time.Second}
	srv := newPublicServer(cfg, http.NotFoundHandler(), discardLog())

	if srv.WriteTimeout != 0 {
		t.Fatalf("WriteTimeout = %v, want 0 (unset) so a long-lived stream is never cut mid-write", srv.WriteTimeout)
	}
}

// TestPublicServerClosesAConnectionWithNoBodyBytes reproduces the finding
// this server construction exists to close: a client that sends complete
// headers announcing a body, then never sends any body bytes, pins a
// goroutine and a socket indefinitely once nothing bounds the read - net/http
// drains an announced-but-unsent body on the same read path a handler's own
// io.ReadAll would use, with or without a credential ever being checked. With
// ReadTimeout wired from SRS_REQUEST_TIMEOUT, the connection must be closed
// within a bounded multiple of the configured timeout, not left open.
func TestPublicServerClosesAConnectionWithNoBodyBytes(t *testing.T) {
	const requestTimeout = 200 * time.Millisecond

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// decodeCreate's own shape: read the body before answering. A body
		// that never arrives must unblock this Read with an error once
		// ReadTimeout fires - not hang the goroutine forever the way an
		// unbounded read would.
		buf := make([]byte, 1024)
		_, err := r.Body.Read(buf)
		if err == nil {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusRequestTimeout)
	})

	cfg := &config.Config{APIAddr: ":0", RequestTimeout: requestTimeout}
	ts := httptest.NewUnstartedServer(handler)
	ts.Config = newPublicServer(cfg, handler, discardLog())
	ts.Start()
	defer ts.Close()

	conn, err := net.Dial("tcp", ts.Listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Complete headers, a Content-Length announcing a body, and then no body
	// bytes at all - the exact shape of the finding's own 200-connection
	// reproduction, driven at n=1 here since the mechanism is per-connection.
	if _, err := fmt.Fprintf(conn, "POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 1000\r\n\r\n"); err != nil {
		t.Fatalf("write request: %v", err)
	}

	start := time.Now()
	_ = conn.SetReadDeadline(start.Add(5 * time.Second))
	buf := make([]byte, 1)
	_, readErr := conn.Read(buf)
	elapsed := time.Since(start)

	// bufio's own 5s test-level deadline is the failure signal for "stayed
	// open indefinitely"; anything the server itself closes returns before
	// that, whether as an EOF or a written response.
	if readErr != nil && elapsed >= 5*time.Second {
		t.Fatalf("connection was still open after %v with no ReadTimeout-driven close (err=%v)", elapsed, readErr)
	}
	// A bounded multiple of requestTimeout, not the 40x-the-configured-
	// timeout, 8x-ReadHeaderTimeout hang the finding's own reproduction
	// measured with no ReadTimeout wired at all.
	if elapsed > 10*requestTimeout {
		t.Fatalf("connection closed after %v, want within a bounded multiple of the configured %v timeout", elapsed, requestTimeout)
	}
}
