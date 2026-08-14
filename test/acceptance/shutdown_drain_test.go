//go:build acceptance

// The sequencing that makes cmd/server's shutdown drain persistence AFTER
// streams, not concurrently with them, lives in exactly one place: run()'s
// own drain block. Every other test proving that ordering matters - the
// unit tests on persistTracker.Drain and StreamGate.Drain individually,
// reportAbandonedWork's own table tests - replays a reconstruction of the
// sequencing, never run() itself, because run() dials real listeners and
// reads a real signal.NotifyContext and cannot be driven as a unit (see its
// own package comment). A future revert of the two-line ordering back to
// launching both drains as WaitGroup siblings would leave every one of
// those tests green; only a real SIGTERM against the compiled binary, with
// a real detached write still in flight, reaches the actual call site.
//
// The natural window in which that revert loses data is native-Postgres
// fast: microseconds between a stream ending and the drain block finishing
// public.Shutdown/admin.Shutdown and returning to the deferred pool.Close.
// A trigger that sleeps on the exact UPDATE the detached write performs,
// scoped to this test's own owner id so nothing else in a shared database
// is slowed down, widens that window to hundreds of milliseconds - long
// enough for a completely unwatched process exit (not pool.Close() itself,
// which only reclaims idle connections - see puddle.Pool.Close - but the
// process terminating out from under a goroutine the drain never waited
// for) to reliably beat the write under the reverted ordering, and long
// enough for the correct ordering to reliably wait it out instead.
package acceptance

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
)

const (
	drainPinOwner = "owner-shutdown-drain-pin"
	drainPinToken = "shutdown-drain-pin-token"
	drainPinModel = "shutdown-drain-pin-model"
)

// installResponseUpdateDelay adds a trigger that sleeps delay before every
// UPDATE on a responses row owned by drainPinOwner, and returns a func that
// removes both the trigger and its function. Scoped by owner id, not
// applied to the whole table, so a concurrent run of any other test against
// the same database is never slowed by this one.
func installResponseUpdateDelay(t testing.TB, dsn string, delay time.Duration) func() {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("shutdown drain pin: connect for trigger setup: %v", err)
	}

	// Idempotent, not merely additive: a previous run of this same test,
	// killed or timed out before its own cleanup ran (the realistic way
	// this leftover appears - a still-running child process holding a lock
	// this cleanup's own DROP blocks on until that process finally exits),
	// must not make every later run fail on "trigger already exists"
	// instead of on the property this test actually checks.
	_, _ = conn.Exec(ctx, `drop trigger if exists zz_shutdown_drain_pin_trigger on responses`)
	_, _ = conn.Exec(ctx, `drop function if exists zz_shutdown_drain_pin_delay()`)

	fn := fmt.Sprintf(`create or replace function zz_shutdown_drain_pin_delay() returns trigger as $$
begin
  if new.owner_id = '%s' then
    perform pg_sleep(%f);
  end if;
  return new;
end;
$$ language plpgsql`, drainPinOwner, delay.Seconds())

	if _, err := conn.Exec(ctx, fn); err != nil {
		conn.Close(ctx)
		t.Fatalf("shutdown drain pin: create trigger function: %v", err)
	}
	if _, err := conn.Exec(ctx, `create trigger zz_shutdown_drain_pin_trigger before update on responses for each row execute function zz_shutdown_drain_pin_delay()`); err != nil {
		conn.Close(ctx)
		t.Fatalf("shutdown drain pin: create trigger: %v", err)
	}

	return func() {
		_, _ = conn.Exec(context.Background(), `drop trigger if exists zz_shutdown_drain_pin_trigger on responses`)
		_, _ = conn.Exec(context.Background(), `drop function if exists zz_shutdown_drain_pin_delay()`)
		conn.Close(context.Background())
	}
}

// responseStatus reads back the one row this test's owner ever writes.
// Opened fresh, after the child process has already exited, rather than
// reusing any connection the test held earlier: the whole point is to see
// what actually landed in the database once the process is gone, not what
// an in-process handle still believes.
func responseStatus(t testing.TB, dsn string) (status string, found bool) {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("shutdown drain pin: connect to read back status: %v", err)
	}
	defer conn.Close(ctx)

	row := conn.QueryRow(ctx, `select status from responses where owner_id = $1 order by created_at desc limit 1`, drainPinOwner)
	if err := row.Scan(&status); err != nil {
		if err == pgx.ErrNoRows {
			return "", false
		}
		t.Fatalf("shutdown drain pin: query response row: %v", err)
	}
	return status, true
}

// drainPinChunk renders one raw chat.completion.chunk, the shape
// fakeupstream's Step.Chunks expects (unwrapped: writeStream adds the
// "data: "/blank-line framing itself) - the same envelope
// internal/fakeupstream/scenarios.go's own deltaChunk/finishChunk build,
// reproduced here rather than imported because those are package-private.
func drainPinChunk(delta string) string {
	if delta == "" {
		return fmt.Sprintf(`{"id":"chatcmpl-drain-pin","object":"chat.completion.chunk","created":0,"model":%q,"choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}`, drainPinModel)
	}
	return fmt.Sprintf(`{"id":"chatcmpl-drain-pin","object":"chat.completion.chunk","created":0,"model":%q,"choices":[{"index":0,"delta":{"content":%q},"finish_reason":null}]}`, drainPinModel, delta)
}

// waitForSSELine scans body line by line for a "data:" frame containing
// want, returning true the instant one arrives. It gives up - returning
// false - the moment the child process is reported exited, rather than
// blocking on a read that can now never produce anything.
func waitForSSELine(t testing.TB, body io.Reader, pe *processExit, out *syncBuffer, want string) bool {
	t.Helper()
	lines := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(body)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "data:") && strings.Contains(line, want) {
				select {
				case lines <- line:
				default:
				}
				return
			}
		}
	}()

	select {
	case <-lines:
		return true
	case <-pe.done:
		t.Logf("process exited while waiting for an SSE frame containing %q; combined output:\n%s", want, out.String())
		return false
	case <-time.After(10 * time.Second):
		t.Logf("timed out after 10s waiting for an SSE frame containing %q; combined output:\n%s", want, out.String())
		return false
	}
}

// waitForShutdownGate polls a trivial, unrelated store:false create until
// it starts answering 503, proving BeginShutdown has actually run in the
// real process rather than merely assuming SIGTERM was handled by some
// fixed deadline. errors.go's writeShuttingDown is deliberately opaque -
// its body is byte-for-byte the same text a degraded start answers with,
// by design (see that function's own doc comment on why disclosing
// "shutting down" pre-auth would be a lifecycle-state leak) - so a 503 is
// the only signal available here; a store:false request succeeding right
// up until SIGTERM and only then starting to 503, against a store this
// test never degrades, has no other explanation.
func waitForShutdownGate(t testing.TB, baseURL string, pe *processExit) {
	t.Helper()
	probe := fmt.Sprintf(`{"model":%q,"store":false,"input":[{"role":"user","content":"shutdown gate probe"}]}`, drainPinModel)
	deadline := time.Now().Add(5 * time.Second)
	var lastStatus int
	var lastBody string
	var lastErr error
	for time.Now().Before(deadline) {
		select {
		case <-pe.done:
			t.Fatal("process exited before the shutdown gate ever became active")
		default:
		}

		req, err := http.NewRequest(http.MethodPost, baseURL+"/v1/responses", strings.NewReader(probe))
		if err != nil {
			t.Fatalf("build shutdown-gate probe request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+drainPinToken)
		resp, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
		if err == nil {
			respBody, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			lastStatus, lastBody, lastErr = resp.StatusCode, string(respBody), nil
			if resp.StatusCode == http.StatusServiceUnavailable {
				return
			}
		} else {
			lastErr = err
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("shutdown gate never became active within 5s of SIGTERM; last probe: status=%d body=%q err=%v", lastStatus, lastBody, lastErr)
}

// TestShutdownDrainsPersistenceScheduledByADrainingStreamThroughTheRealBinary
// pins run()'s own drain-ordering call site: a stream held open by the fake
// upstream is proven genuinely mid-flight (a real content delta has crossed
// the wire), SIGTERM is sent to the real child process and the shutdown
// gate is confirmed active before the hold is released, and the hold's
// release ends the upstream connection without ever reaching a clean
// finish - the shape that routes through createStreaming's own detached,
// tracked schedulePersist path (see finishTurn's callers), not the
// synchronous one a clean completion would take. If the persistence drain
// no longer runs after the stream drain, the artificial delay this test
// installs on the write reliably outlasts the gap between the drain block
// returning and the process actually exiting, and the row is found stuck
// at "in_progress" - or never written at all - instead of the real
// terminal status the upstream disconnect always produces.
func TestShutdownDrainsPersistenceScheduledByADrainingStreamThroughTheRealBinary(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}

	binary := resolveBinary(t)
	if binary == "" {
		return
	}

	removeTrigger := installResponseUpdateDelay(t, dsn, 500*time.Millisecond)
	defer removeTrigger()

	release := make(chan struct{})
	fake := fakeupstream.New()
	holdAfterTwo := 2
	fake.Register(drainPinModel, fakeupstream.Scenario{Steps: []fakeupstream.Step{{
		Status: 200,
		Chunks: []string{
			drainPinChunk(""),
			drainPinChunk("partial"),
		},
		Timing: &fakeupstream.Timing{HoldAfter: &holdAfterTwo, Release: release},
	}}})
	upstreamServer := httptest.NewServer(fake)
	defer func() {
		fake.Close()
		upstreamServer.Close()
	}()

	apiAddr, adminAddr := reserveTwoPorts(t)
	env := append(withoutPrefix(os.Environ(), "SRS_"),
		"SRS_API_ADDR="+apiAddr,
		"SRS_ADMIN_ADDR="+adminAddr,
		"SRS_UPSTREAM_BASE_URL="+upstreamServer.URL,
		"SRS_UPSTREAM_API_KEY_MODE=passthrough",
		"SRS_AUTH_MODE=static",
		"SRS_AUTH_STATIC_TOKENS=owner="+drainPinOwner+":"+drainPinToken,
		"SRS_REDIS_ENABLED=false",
		"SRS_POSTGRES_DSN="+dsn,
		"SRS_JOBS_ENABLED=false",
		// Generous relative to the 500ms artificial delay above: this
		// budget exists so the CORRECT ordering has plenty of room to
		// finish waiting, not to bound the race itself, which the trigger
		// already does.
		"SRS_DRAIN_TIMEOUT=5s",
	)

	cmd, out, exited := bootProcess(t, binary, env)
	if cmd == nil {
		return
	}
	registerStop(t, cmd, exited)
	awaitReady(t, adminAddr, exited, out)

	baseURL := "http://" + apiAddr

	body := fmt.Sprintf(`{"model":%q,"store":true,"stream":true,"input":[{"role":"user","content":"shutdown drain pin probe"}]}`, drainPinModel)
	req, err := http.NewRequest(http.MethodPost, baseURL+"/v1/responses", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build streaming request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+drainPinToken)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /v1/responses (streaming): %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		t.Fatalf("POST /v1/responses (streaming) status = %d, want 200; body=%s", resp.StatusCode, respBody)
	}

	// Wait for the real content delta - not just response.created, which
	// createStreaming writes before it has even dialled the upstream - so
	// the stream is proven genuinely mid-flight, not merely started.
	if !waitForSSELine(t, resp.Body, exited, out, `"partial"`) {
		t.Fatal("never observed the scripted content delta on the wire: this run proves nothing about draining a live stream")
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}

	// Confirm the shutdown gate is actually active - the same 503 an
	// unauthenticated caller would see per errors.go's writeShuttingDown -
	// before releasing the hold, so persistence really is scheduled AFTER
	// shutdown begins, not merely near it.
	waitForShutdownGate(t, baseURL, exited)

	close(release)

	select {
	case <-exited.done:
	case <-time.After(8 * time.Second):
		t.Fatal("process did not exit within 8s of SIGTERM: a persistence write the drain never waited for can hang shutdown well past its own drain timeout, which is itself an observable instance of this defect")
	}

	status, found := responseStatus(t, dsn)
	if !found {
		t.Fatalf("no response row for owner %s was ever written; combined process output:\n%s", drainPinOwner, out.String())
	}
	if status == "in_progress" {
		t.Fatalf("response status = %q after the process exited, want a terminal status: the detached write finishTurn scheduled while this stream was draining never landed before the process exited; combined process output:\n%s", status, out.String())
	}
}
