//go:build acceptance

package acceptance

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/ids"
	"github.com/stateful-responses/stateful-responses-server/internal/store"
)

// TestJobRunnerReapsStaleResponseThroughTheRealBinary pins the one line in
// cmd/server's run() that actually starts internal/jobs.Runner. Every other
// test in this package boots the binary with SRS_JOBS_ENABLED=false
// (buildServerEnv's own fixed default, kept off so the rest of this suite's
// timing stays deterministic), so without this test nothing in the whole
// module would fail if that wiring were ever deleted from run() - internal/
// jobs' own test suite proves the Runner type is correct in isolation, not
// that the compiled binary ever constructs and starts one.
func TestJobRunnerReapsStaleResponseThroughTheRealBinary(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}

	binary := resolveBinary(t)
	if binary == "" {
		return
	}

	ctx := context.Background()
	s, err := store.OpenPostgres(ctx, store.PostgresOptions{DSN: dsn})
	if err != nil {
		t.Fatalf("OpenPostgres: %v", err)
	}
	defer s.Close()

	const owner = "owner-jobs-acceptance"
	resp, err := s.CreateResponse(ctx, store.NewResponse{
		ID: ids.Mint(ids.PrefixResponse), OwnerID: owner, Model: "acceptance-model",
		Status: store.StatusInProgress, CreatedAt: time.Now().Add(-1 * time.Hour),
	})
	if err != nil {
		t.Fatalf("CreateResponse: %v", err)
	}
	t.Cleanup(func() { _ = s.DeleteResponse(context.Background(), owner, resp.ID) })

	apiAddr, adminAddr := reserveTwoPorts(t)
	env := append(withoutPrefix(os.Environ(), "SRS_"),
		"SRS_API_ADDR="+apiAddr,
		"SRS_ADMIN_ADDR="+adminAddr,
		// Never dialled: this test never sends a create request, only
		// waits on the reaper, so the upstream only needs to satisfy
		// config validation's own url.Parse check.
		"SRS_UPSTREAM_BASE_URL=http://127.0.0.1:1",
		"SRS_UPSTREAM_API_KEY_MODE=passthrough",
		"SRS_AUTH_MODE=static",
		"SRS_AUTH_STATIC_TOKENS=owner="+acceptanceOwner+":"+acceptanceToken,
		"SRS_REDIS_ENABLED=false",
		"SRS_POSTGRES_DSN="+dsn,
		"SRS_JOBS_ENABLED=true",
		"SRS_JOBS_POLL_INTERVAL=200ms",
		"SRS_JOBS_REAPER_TIMEOUT=1s",
	)

	cmd, out, exited := bootProcess(t, binary, env)
	if cmd == nil {
		return
	}
	registerStop(t, cmd, exited)
	awaitReady(t, adminAddr, exited, out)

	deadline := time.Now().Add(10 * time.Second)
	for {
		got, err := s.GetResponse(ctx, owner, resp.ID)
		if err != nil {
			t.Fatalf("GetResponse: %v", err)
		}
		if got.Status == store.StatusFailed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("response %s was never reaped by the running binary (last status %q); if this is the only failure, check that cmd/server's run() still starts internal/jobs.Runner", resp.ID, got.Status)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
