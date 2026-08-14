//go:build acceptance

// This file is the one place every later acceptance suite in this package
// gets its running server from: startHarness boots the real compiled
// binary as a genuine operating-system process, wires it to an in-process
// fake upstream, and waits for it to prove itself ready over its own
// admin listener before handing back anything a client-driving test could
// touch. A harness two layers below a real SDK client earns no trust from
// the tests it merely lets pass - a binary that was never built, a server
// that silently failed to boot, or a child process still running after
// its owning test ended would all leave every suite built on top green
// for the wrong reason - so every failure mode below is proven separately
// from the positive path it guards.
package acceptance

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/stateful-responses/stateful-responses-server/internal/fakeupstream"
	"github.com/stateful-responses/stateful-responses-server/internal/obs"
)

// acceptanceToken and acceptanceOwner are the harness's own fixed identity:
// every running server this file boots is configured with exactly this one
// static credential, so a client-driving test never has to mint its own.
const (
	acceptanceToken = "acceptance-token"
	acceptanceOwner = "acceptance-owner"
)

// acceptanceBinaryEnv names the escape hatch that lets a developer or CI
// point at an already-built binary living somewhere other than this
// module's own bin/ directory.
const acceptanceBinaryEnv = "SRS_ACCEPTANCE_BINARY"

// readyTimeout, readyPollInterval and killGrace are vars, not consts, so a
// test proving awaitReady's or registerStop's own timing behaviour can
// shrink them and observe a real deadline without paying the production
// bound out in wall-clock time; every ordinary caller gets the real values.
var (
	readyTimeout      = 30 * time.Second
	readyPollInterval = 100 * time.Millisecond
	killGrace         = 20 * time.Second
)

// harness is a running acceptance server: BaseURL and AdminURL are its two
// real listeners, Token is the one bearer credential it accepts, and
// Upstream is the very fake instance the process is configured against, so
// a test can assert on what the server actually sent upstream as well as
// on what it answered a client with.
type harness struct {
	BaseURL  string
	AdminURL string
	Token    string
	Upstream *fakeupstream.Server

	cmd *exec.Cmd
}

// syncBuffer collects a subprocess's combined stdout and stderr under a
// mutex: exec.Cmd copies into Stdout and Stderr from two separate
// goroutines whenever they are not literally the same *os.File, so a plain
// bytes.Buffer here would race under -race the moment a child ever wrote
// to both streams.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// moduleRoot locates the directory holding this module's own go.mod by
// walking up from this test file's own compile-time path, which - unlike
// the process's working directory - is fixed regardless of which
// directory `go test` happens to be invoked from.
func moduleRoot(t testing.TB) string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatalf("acceptance: runtime.Caller(0) failed; cannot locate this test file's own path")
		return ""
	}
	dir := filepath.Dir(thisFile)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("acceptance: walked up from %s to filesystem root without finding go.mod", thisFile)
			return ""
		}
		dir = parent
	}
}

// defaultBinaryPath is where `make build` puts the server binary, expressed
// relative to the module root rather than to `go test`'s own working
// directory (always this package's directory, never the repository root).
func defaultBinaryPath(t testing.TB) string {
	t.Helper()
	return filepath.Join(moduleRoot(t), "bin", "stateful-responses-server")
}

// resolveBinary finds the compiled server binary this harness will exec,
// preferring an explicit override over the default build output path, and
// fails loudly - naming the one command that fixes it - rather than
// letting a missing binary surface later as an inscrutable exec error or a
// readiness timeout with nothing to point at.
func resolveBinary(t testing.TB) string {
	t.Helper()
	path := os.Getenv(acceptanceBinaryEnv)
	if path == "" {
		path = defaultBinaryPath(t)
	}
	info, err := os.Stat(path)
	if err != nil || info.IsDir() {
		t.Fatalf("acceptance binary not found at %s: run make build first", path)
		return ""
	}
	return path
}

// withoutPrefix drops every entry of env whose key starts with prefix,
// order preserved otherwise. Used to strip any inherited SRS_-prefixed
// variable before this file appends its own: os/exec hands the child
// process's environment to the platform unchanged, and a duplicate key in
// that list is resolved by whichever getenv scan order the child's own C
// library happens to use, which is not guaranteed to prefer the last
// entry - the only way to be sure this file's own value wins is to remove
// every other candidate first.
func withoutPrefix(env []string, prefix string) []string {
	out := make([]string, 0, len(env))
	for _, kv := range env {
		if strings.HasPrefix(kv, prefix) {
			continue
		}
		out = append(out, kv)
	}
	return out
}

// buildServerEnv renders the acceptance server's whole environment block:
// the two listener addresses, the in-process fake as its upstream, a
// passthrough credential policy so a caller's own bearer reaches the fake
// verbatim, the harness's own fixed static identity, and both optional
// dependencies turned off so a caller with no Redis and no
// TEST_DATABASE_URL still gets a fully working store:false server.
// postgresDSN is only ever added when non-empty, rather than always set to
// a possibly-empty value, so a build that never runs against Postgres
// exercises the exact same "no DSN configured" path config.Load's own
// Postgres.Configured degrades to in production.
func buildServerEnv(apiAddr, adminAddr, upstreamURL, postgresDSN string) []string {
	env := withoutPrefix(os.Environ(), "SRS_")
	env = append(env,
		"SRS_API_ADDR="+apiAddr,
		"SRS_ADMIN_ADDR="+adminAddr,
		"SRS_UPSTREAM_BASE_URL="+upstreamURL,
		"SRS_UPSTREAM_API_KEY_MODE=passthrough",
		"SRS_AUTH_MODE=static",
		"SRS_AUTH_STATIC_TOKENS=owner="+acceptanceOwner+":"+acceptanceToken,
		"SRS_REDIS_ENABLED=false",
		"SRS_JOBS_ENABLED=false",
	)
	if postgresDSN != "" {
		env = append(env, "SRS_POSTGRES_DSN="+postgresDSN)
	}
	return env
}

// reserveTwoPorts hands back two distinct, currently-free loopback
// addresses. Both listeners are held open simultaneously and closed only
// once both addresses are already known, so the OS can never hand out the
// same port for both - the one race reserving them sequentially, one
// bind-then-close at a time, would actually risk.
func reserveTwoPorts(t testing.TB) (apiAddr, adminAddr string) {
	t.Helper()
	l1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve api port: %v", err)
		return "", ""
	}
	l2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = l1.Close()
		t.Fatalf("reserve admin port: %v", err)
		return "", ""
	}
	apiAddr = l1.Addr().String()
	adminAddr = l2.Addr().String()
	if err := l1.Close(); err != nil {
		t.Fatalf("release reserved api port %s: %v", apiAddr, err)
		return "", ""
	}
	if err := l2.Close(); err != nil {
		t.Fatalf("release reserved admin port %s: %v", adminAddr, err)
		return "", ""
	}
	return apiAddr, adminAddr
}

// processExit is the outcome of the one cmd.Wait call this file ever makes
// for a given process, published so any number of independent readers -
// awaitReady and registerStop's own cleanup both need to learn it - can
// observe it without racing each other to consume a single-use signal. done
// is closed exactly once; a closed channel can be received from any number
// of times without blocking, unlike a single-buffered channel drained by
// whichever reader reaches it first - which is what let registerStop's own
// cleanup block forever the moment awaitReady had already consumed the one
// value on the "process exits before ever reporting ready" path (a port
// already taken, a fatal config error, anything that kills the process
// before /readyz answers): registerStop would burn the whole killGrace
// waiting for a value nothing would ever send again, call Kill on an
// already-dead process, and then block on a second receive that could never
// fire either. err is only safe to read once a receive on done has
// completed: that receive happens-after the close, which happens-after the
// goroutine below assigns err, so no separate lock is needed for it.
type processExit struct {
	done chan struct{}
	err  error
}

// watchProcess runs the single cmd.Wait call for cmd and publishes the
// result through the returned *processExit.
func watchProcess(cmd *exec.Cmd) *processExit {
	pe := &processExit{done: make(chan struct{})}
	go func() {
		pe.err = cmd.Wait()
		close(pe.done)
	}()
	return pe
}

// bootProcess execs binary with env, capturing its combined stdout and
// stderr into a buffer any later failure message can embed, and returns the
// one *processExit both awaitReady and registerStop read from - see that
// type's own doc comment for why a plain channel cannot safely serve both.
func bootProcess(t testing.TB, binary string, env []string) (*exec.Cmd, *syncBuffer, *processExit) {
	t.Helper()
	cmd := exec.Command(binary)
	cmd.Env = env
	out := &syncBuffer{}
	cmd.Stdout = out
	cmd.Stderr = out

	if err := cmd.Start(); err != nil {
		t.Fatalf("start acceptance binary %s: %v", binary, err)
		return nil, nil, nil
	}

	return cmd, out, watchProcess(cmd)
}

// registerStop arranges for cmd to be stopped when t ends: SIGTERM first,
// the same signal a Kubernetes pod's own preStop would send, then up to
// killGrace for it to exit on its own before escalating to SIGKILL. A test
// left running forever by a child it forgot to stop is exactly the kind of
// failure this harness exists to make impossible; every path through this
// cleanup ends only once pe.done confirms the process is actually gone -
// including the escalation path, where returning right after Kill without
// that confirmation would let this test's own process-table entry outlive
// the test that spawned it.
func registerStop(t testing.TB, cmd *exec.Cmd, pe *processExit) {
	t.Helper()
	t.Cleanup(func() {
		proc := cmd.Process
		if proc == nil {
			return
		}
		if err := proc.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
			// A signal that failed for a reason other than the process
			// already being gone still leaves pe.done as the authority on
			// whether it is running; the select below settles that either
			// way.
			_ = err
		}
		select {
		case <-pe.done:
			return
		case <-time.After(killGrace):
		}
		_ = proc.Kill()
		<-pe.done
	})
}

// awaitReady polls adminAddr's own /readyz until it answers exactly 200, pe
// reports the process has already ended, or readyTimeout elapses -
// whichever happens first - and fails t loudly with the process's own
// captured output in every losing case, rather than a bare timeout with
// nothing to point at. A process that exits before ever becoming ready is
// reported the moment that is known, not after waiting out the rest of the
// deadline regardless.
func awaitReady(t testing.TB, adminAddr string, pe *processExit, out *syncBuffer) {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	url := "http://" + adminAddr + "/readyz"
	deadline := time.After(readyTimeout)
	ticker := time.NewTicker(readyPollInterval)
	defer ticker.Stop()

	for {
		if readyOnce(client, url) {
			return
		}
		select {
		case <-pe.done:
			t.Fatalf("acceptance server exited before reporting ready at %s (exit result: %v); combined output:\n%s", url, pe.err, out.String())
			return
		case <-deadline:
			t.Fatalf("acceptance server did not report ready at %s within %s; combined output:\n%s", url, readyTimeout, out.String())
			return
		case <-ticker.C:
		}
	}
}

func readyOnce(client *http.Client, url string) bool {
	resp, err := client.Get(url)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// startHarness boots one real, standalone stateful-responses-server process
// against an in-process fake upstream and hands back a harness once it has
// proven itself ready - never before. Every dependency it needs beyond the
// binary itself (a free port pair, the fake upstream's own listener) is
// resolved here so a caller only ever has to name what it wants to send the
// running server, never how it got there.
func startHarness(t testing.TB) *harness {
	t.Helper()

	binary := resolveBinary(t)
	if binary == "" {
		return nil
	}

	fake := fakeupstream.Default()
	upstreamServer := httptest.NewServer(fake)
	t.Cleanup(func() {
		// fake's own Close must run before upstreamServer's own: see
		// Server.Close's doc comment on why the reverse order can wedge
		// httptest.Server.Close against a Timing-scripted hold that never
		// got released.
		fake.Close()
		upstreamServer.Close()
	})

	dsn := os.Getenv("TEST_DATABASE_URL")
	apiAddr, adminAddr := reserveTwoPorts(t)
	env := buildServerEnv(apiAddr, adminAddr, upstreamServer.URL, dsn)

	cmd, out, exited := bootProcess(t, binary, env)
	if cmd == nil {
		return nil
	}
	registerStop(t, cmd, exited)
	awaitReady(t, adminAddr, exited, out)

	return &harness{
		BaseURL:  "http://" + apiAddr,
		AdminURL: "http://" + adminAddr,
		Token:    acceptanceToken,
		Upstream: fake,
		cmd:      cmd,
	}
}

// runSuite execs argv[0] (with the rest of argv as its own arguments) in
// dir, carrying SRS_BASE_URL and SRS_API_KEY so an external client suite -
// a real OpenAI SDK test file in Python or Node, driven by a later suite in
// this same package - can point itself at h without any config of its own.
// Its combined output is always logged, so a failing assertion inside that
// external process is readable from this run's own output without anyone
// having to reproduce it by hand.
//
// Three shapes all fail this loudly, on purpose: a command that never
// starts, one that exits non-zero, and - the one a green suite could
// otherwise hide behind - one that exits zero but writes nothing at all.
// An external test runner that was never actually invoked, or was invoked
// against the wrong interpreter and silently collected zero tests, tends to
// still exit 0; treating silence as success would let exactly that pass as
// if it had run.
func (h *harness) runSuite(t testing.TB, name, dir string, argv ...string) {
	t.Helper()
	if len(argv) == 0 {
		t.Fatalf("runSuite(%s): no command given", name)
		return
	}

	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Dir = dir
	cmd.Env = append(withoutPrefix(os.Environ(), "SRS_"),
		"SRS_BASE_URL="+h.BaseURL,
		"SRS_API_KEY="+h.Token,
	)
	out := &syncBuffer{}
	cmd.Stdout = out
	cmd.Stderr = out

	err := cmd.Run()
	output := out.String()
	t.Logf("runSuite(%s): %v: combined output:\n%s", name, argv, output)

	if err != nil {
		t.Fatalf("runSuite(%s): %v failed: %v; combined output:\n%s", name, argv, err, output)
		return
	}
	if strings.TrimSpace(output) == "" {
		t.Fatalf("runSuite(%s): %v exited 0 but produced no output at all; a suite that never actually ran must not read as a pass", name, argv)
		return
	}
}

// scrape reads and parses h's own /metrics endpoint. No Accept header is
// set: expfmt.Negotiate (which promhttp's handler uses even with
// EnableOpenMetrics on) falls back to the classic text exposition format
// exactly when the request carries none, which is the one format
// expfmt.TextParser below can read.
func (h *harness) scrape(t testing.TB) map[string]*dto.MetricFamily {
	t.Helper()
	resp, err := http.Get(h.AdminURL + "/metrics")
	if err != nil {
		t.Fatalf("scrape %s/metrics: %v", h.AdminURL, err)
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("scrape %s/metrics: status = %d, want %d (body=%s)", h.AdminURL, resp.StatusCode, http.StatusOK, body)
		return nil
	}

	// A zero-value TextParser leaves its own naming scheme at
	// model.UnsetValidation, which TextToMetricFamilies rejects outright
	// rather than silently defaulting: this server's own metric names are
	// the plain ASCII/underscore shape the classic exposition format has
	// always assumed, so LegacyValidation - not the newer UTF8Validation -
	// is what actually matches what request the format itself.
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(resp.Body)
	if err != nil {
		t.Fatalf("scrape %s/metrics: parse response body: %v", h.AdminURL, err)
		return nil
	}
	return families
}

// labelsMatch reports whether have carries every key/value pair in want,
// ignoring any label on have that want does not mention - the same
// superset match internal/obs/obstest uses to select a single series by
// only the labels a caller cares about.
func labelsMatch(have []*dto.LabelPair, want map[string]string) bool {
	if len(want) == 0 {
		return true
	}
	index := make(map[string]string, len(have))
	for _, pair := range have {
		index[pair.GetName()] = pair.GetValue()
	}
	for k, v := range want {
		if index[k] != v {
			return false
		}
	}
	return true
}

// familyValue sums the Counter or Gauge value of every series under name
// (families keys are already the full wire name; name is the bare metric
// name, prefixed with obs.Namespace the same way it is on the wire) whose
// own labels are a superset of match. Summing rather than requiring exactly
// one match is the point: it lets a gate ask "did any 200 happen on this
// endpoint" against a family that also carries other status codes, methods
// or store modes, without enumerating every one of those it does not care
// about. An absent family reads as 0, the same as one that exists but has
// no matching series - both mean "never observed" to a caller asking this
// question.
func familyValue(families map[string]*dto.MetricFamily, name string, match map[string]string) float64 {
	family := families[obs.Namespace+"_"+name]
	if family == nil {
		return 0
	}
	var sum float64
	for _, m := range family.GetMetric() {
		if !labelsMatch(m.GetLabel(), match) {
			continue
		}
		switch {
		case m.GetCounter() != nil:
			sum += m.GetCounter().GetValue()
		case m.GetGauge() != nil:
			sum += m.GetGauge().GetValue()
		}
	}
	return sum
}

// familySampleCount is familyValue's histogram counterpart, summing every
// matching series' own cumulative observation count.
func familySampleCount(families map[string]*dto.MetricFamily, name string, match map[string]string) uint64 {
	family := families[obs.Namespace+"_"+name]
	if family == nil {
		return 0
	}
	var sum uint64
	for _, m := range family.GetMetric() {
		if !labelsMatch(m.GetLabel(), match) {
			continue
		}
		if hist := m.GetHistogram(); hist != nil {
			sum += hist.GetSampleCount()
		}
	}
	return sum
}

// familySampleSum is familyValue's other histogram counterpart, summing
// every matching series' own cumulative observed value.
func familySampleSum(families map[string]*dto.MetricFamily, name string, match map[string]string) float64 {
	family := families[obs.Namespace+"_"+name]
	if family == nil {
		return 0
	}
	var sum float64
	for _, m := range family.GetMetric() {
		if !labelsMatch(m.GetLabel(), match) {
			continue
		}
		if hist := m.GetHistogram(); hist != nil {
			sum += hist.GetSampleSum()
		}
	}
	return sum
}

// recordingTB lets a test observe that a helper called Fatalf without that
// call reaching the real *testing.T and aborting the test doing the
// observing - the same technique internal/api's own harness_integration_test.go
// uses to prove its helpers fail loudly, reproduced here rather than
// imported since the type itself is unexported there. Overriding only
// Fatalf leaves every other method (Helper, Cleanup, Setenv, ...) forwarded
// to the real *testing.T untouched.
type recordingTB struct {
	testing.TB
	fatalMessages []string
}

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.fatalMessages = append(r.fatalMessages, fmt.Sprintf(format, args...))
}

// closeInheritedPipes is the first line every scripted test process below
// runs, before anything else: bootProcess wires stdout/stderr to a pipe, and
// a shell that forks a still-running child at the moment its own parent
// signals it (the "sleep 1" inside one of these scripts' own loops, say)
// leaves that orphaned child holding the pipe's write end open - Go's own
// io.Copy goroutine reading the other end then blocks well past the parent
// process's own death, since a pipe has no reader-visible EOF until every
// process holding its write end has closed it, and cmd.Wait does not
// return until that copy has finished. Redirecting to /dev/null here means
// no process this script ever forks holds that pipe open at all, so a
// killed parent's own exit is what actually unblocks cmd.Wait, not
// whatever the last forked child happened to still be doing.
const closeInheritedPipes = "exec >/dev/null 2>&1"

// writeExecutable writes an executable file under dir and returns its path,
// for the handful of tests below that need a real process with scriptable
// signal behaviour (ignoring SIGTERM, say) rather than the real server
// binary itself.
func writeExecutable(t testing.TB, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
		t.Fatalf("write %s: %v", path, err)
		return ""
	}
	return path
}

// waitForFile polls for path to exist, bounded by a fixed deadline, rather
// than sleeping a fixed guess and hoping a background script has gotten far
// enough by then.
func waitForFile(t testing.TB, path string) {
	t.Helper()
	const timeout = 5 * time.Second
	deadline := time.Now().Add(timeout)
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("waitForFile: %s did not appear within %s", path, timeout)
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// createTurnBody renders the minimal POST /v1/responses body a store:false
// turn against model needs.
func createTurnBody(model string) string {
	return fmt.Sprintf(`{"model":%q,"store":false,"input":[{"role":"user","content":"acceptance harness probe turn"}]}`, model)
}

// doGet drives one GET request and reports its status code, closing the
// response body itself so a caller never has to remember to.
func doGet(t testing.TB, url string) int {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
		return 0
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

// doPost drives one POST request with an optional bearer and reports its
// status code and body, closing the response itself.
func doPost(t testing.TB, url, bearer, body string) (status int, respBody []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request for %s: %v", url, err)
		return 0, nil
	}
	req.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
		return 0, nil
	}
	defer resp.Body.Close()
	respBody, err = io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("POST %s: read response body: %v", url, err)
		return 0, nil
	}
	return resp.StatusCode, respBody
}

func containsExact(env []string, want string) bool {
	for _, kv := range env {
		if kv == want {
			return true
		}
	}
	return false
}

func hasKey(env []string, key string) bool {
	for _, kv := range env {
		if strings.HasPrefix(kv, key+"=") {
			return true
		}
	}
	return false
}

func strPtr(s string) *string   { return &s }
func f64Ptr(f float64) *float64 { return &f }
func u64Ptr(u uint64) *uint64   { return &u }

func labelPairs(kv map[string]string) []*dto.LabelPair {
	pairs := make([]*dto.LabelPair, 0, len(kv))
	for k, v := range kv {
		pairs = append(pairs, &dto.LabelPair{Name: strPtr(k), Value: strPtr(v)})
	}
	return pairs
}

func counterMetric(value float64, labels map[string]string) *dto.Metric {
	return &dto.Metric{Label: labelPairs(labels), Counter: &dto.Counter{Value: f64Ptr(value)}}
}

func gaugeMetric(value float64, labels map[string]string) *dto.Metric {
	return &dto.Metric{Label: labelPairs(labels), Gauge: &dto.Gauge{Value: f64Ptr(value)}}
}

func histogramMetric(count uint64, sum float64, labels map[string]string) *dto.Metric {
	return &dto.Metric{Label: labelPairs(labels), Histogram: &dto.Histogram{SampleCount: u64Ptr(count), SampleSum: f64Ptr(sum)}}
}

// --- moduleRoot, defaultBinaryPath, resolveBinary ---

func TestModuleRootLocatesGoMod(t *testing.T) {
	root := moduleRoot(t)
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("moduleRoot() = %s, but it has no go.mod: %v", root, err)
	}
}

func TestDefaultBinaryPathIsUnderModuleRoot(t *testing.T) {
	want := filepath.Join(moduleRoot(t), "bin", "stateful-responses-server")
	if got := defaultBinaryPath(t); got != want {
		t.Fatalf("defaultBinaryPath() = %s, want %s", got, want)
	}
}

func TestResolveBinaryFailsLoudlyWhenMissing(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	t.Setenv(acceptanceBinaryEnv, missing)

	stub := &recordingTB{TB: t}
	got := resolveBinary(stub)

	if len(stub.fatalMessages) != 1 {
		t.Fatalf("Fatalf calls = %d, want exactly 1; messages: %v", len(stub.fatalMessages), stub.fatalMessages)
	}
	if !strings.Contains(stub.fatalMessages[0], "run make build first") {
		t.Fatalf("failure message %q does not say to run make build first", stub.fatalMessages[0])
	}
	if got != "" {
		t.Fatalf("resolveBinary returned %q after failing, want empty", got)
	}
}

func TestResolveBinaryFailsLoudlyWhenPathIsADirectory(t *testing.T) {
	t.Setenv(acceptanceBinaryEnv, t.TempDir())

	stub := &recordingTB{TB: t}
	resolveBinary(stub)

	if len(stub.fatalMessages) != 1 {
		t.Fatalf("Fatalf calls = %d, want exactly 1; messages: %v", len(stub.fatalMessages), stub.fatalMessages)
	}
	if !strings.Contains(stub.fatalMessages[0], "run make build first") {
		t.Fatalf("failure message %q does not say to run make build first", stub.fatalMessages[0])
	}
}

func TestResolveBinaryAcceptsAnExplicitPath(t *testing.T) {
	path := writeExecutable(t, t.TempDir(), "fake-binary", "#!/bin/sh\n")
	t.Setenv(acceptanceBinaryEnv, path)

	if got := resolveBinary(t); got != path {
		t.Fatalf("resolveBinary() = %q, want %q", got, path)
	}
}

// --- reserveTwoPorts ---

func TestReserveTwoPortsReturnsDistinctReusableAddresses(t *testing.T) {
	for i := 0; i < 5; i++ {
		apiAddr, adminAddr := reserveTwoPorts(t)
		if apiAddr == "" || adminAddr == "" {
			t.Fatalf("round %d: reserveTwoPorts returned an empty address: api=%q admin=%q", i, apiAddr, adminAddr)
		}
		if apiAddr == adminAddr {
			t.Fatalf("round %d: api and admin addresses are identical (%s); they must be two distinct ports", i, apiAddr)
		}
		for _, addr := range []string{apiAddr, adminAddr} {
			l, err := net.Listen("tcp", addr)
			if err != nil {
				t.Fatalf("round %d: reserved address %s could not be bound again immediately after release: %v", i, addr, err)
			}
			l.Close()
		}
	}
}

// --- withoutPrefix, buildServerEnv ---

func TestWithoutPrefixDropsOnlyMatchingEntries(t *testing.T) {
	in := []string{"SRS_A=1", "OTHER=2", "SRS_B=3", "ALSO_OTHER=4"}
	got := withoutPrefix(in, "SRS_")
	want := []string{"OTHER=2", "ALSO_OTHER=4"}
	if len(got) != len(want) {
		t.Fatalf("withoutPrefix(%v, %q) = %v, want %v", in, "SRS_", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("withoutPrefix(%v, %q)[%d] = %q, want %q", in, "SRS_", i, got[i], want[i])
		}
	}
}

func TestBuildServerEnvSetsExactExpectedValues(t *testing.T) {
	env := buildServerEnv("127.0.0.1:11111", "127.0.0.1:22222", "http://upstream.example.invalid:9999", "")

	want := []string{
		"SRS_API_ADDR=127.0.0.1:11111",
		"SRS_ADMIN_ADDR=127.0.0.1:22222",
		"SRS_UPSTREAM_BASE_URL=http://upstream.example.invalid:9999",
		"SRS_UPSTREAM_API_KEY_MODE=passthrough",
		"SRS_AUTH_MODE=static",
		"SRS_AUTH_STATIC_TOKENS=owner=acceptance-owner:acceptance-token",
		"SRS_REDIS_ENABLED=false",
		"SRS_JOBS_ENABLED=false",
	}
	for _, w := range want {
		if !containsExact(env, w) {
			t.Fatalf("buildServerEnv() does not contain %q; got %v", w, env)
		}
	}
	if hasKey(env, "SRS_POSTGRES_DSN") {
		t.Fatalf("buildServerEnv() with an empty DSN sets SRS_POSTGRES_DSN anyway; got %v", env)
	}
}

func TestBuildServerEnvIncludesPostgresDSNWhenPresent(t *testing.T) {
	const dsn = "postgres://user:pass@host:5432/db?sslmode=disable"
	env := buildServerEnv("127.0.0.1:1", "127.0.0.1:2", "http://upstream.invalid", dsn)
	if !containsExact(env, "SRS_POSTGRES_DSN="+dsn) {
		t.Fatalf("buildServerEnv() with a DSN does not carry the exact value; got %v", env)
	}
}

func TestBuildServerEnvStripsPreexistingSRSVarsFromInheritedEnvironment(t *testing.T) {
	t.Setenv("SRS_ROGUE_INHERITED_VALUE", "must-not-survive")
	t.Setenv("SRS_API_ADDR", "should-be-overridden-not-duplicated")

	env := buildServerEnv("127.0.0.1:3", "127.0.0.1:4", "http://upstream.invalid", "")

	var apiAddrCount int
	for _, kv := range env {
		if strings.HasPrefix(kv, "SRS_ROGUE_INHERITED_VALUE=") {
			t.Fatalf("buildServerEnv() carried through an unrelated inherited SRS_ variable: %v", env)
		}
		if strings.HasPrefix(kv, "SRS_API_ADDR=") {
			apiAddrCount++
		}
	}
	if apiAddrCount != 1 {
		t.Fatalf("SRS_API_ADDR appears %d times in the child env, want exactly 1: a duplicate lets an inherited value win depending on the platform's own getenv scan order", apiAddrCount)
	}
	if !containsExact(env, "SRS_API_ADDR=127.0.0.1:3") {
		t.Fatalf("buildServerEnv()'s own SRS_API_ADDR did not win over the inherited one; got %v", env)
	}
}

// --- familyValue, familySampleCount, familySampleSum ---

func TestFamilyValueSumsMatchingSeriesAcrossOtherLabelDimensions(t *testing.T) {
	families := map[string]*dto.MetricFamily{
		obs.Namespace + "_probe_requests_total": {
			Metric: []*dto.Metric{
				counterMetric(3, map[string]string{"endpoint": "a", "code": "200"}),
				counterMetric(4, map[string]string{"endpoint": "b", "code": "200"}),
				counterMetric(99, map[string]string{"endpoint": "a", "code": "500"}),
			},
		},
	}

	if got := familyValue(families, "probe_requests_total", map[string]string{"code": "200"}); got != 7 {
		t.Fatalf("familyValue(code=200) = %v, want 7 (sum of the two matching series, not the first or the whole family)", got)
	}
	if got := familyValue(families, "probe_requests_total", map[string]string{"endpoint": "a", "code": "200"}); got != 3 {
		t.Fatalf("familyValue(endpoint=a,code=200) = %v, want 3 (a two-label AND match)", got)
	}
	if got := familyValue(families, "probe_requests_total", map[string]string{"code": "404"}); got != 0 {
		t.Fatalf("familyValue for a code nothing observed = %v, want 0", got)
	}
	if got := familyValue(families, "nonexistent_family", nil); got != 0 {
		t.Fatalf("familyValue for an absent family = %v, want 0", got)
	}
}

func TestFamilyValueSumsGaugeSeriesToo(t *testing.T) {
	families := map[string]*dto.MetricFamily{
		obs.Namespace + "_probe_gauge": {
			Metric: []*dto.Metric{
				gaugeMetric(2.5, map[string]string{"state": "open"}),
				gaugeMetric(1.5, map[string]string{"state": "open"}),
				gaugeMetric(9, map[string]string{"state": "closed"}),
			},
		},
	}
	if got := familyValue(families, "probe_gauge", map[string]string{"state": "open"}); got != 4 {
		t.Fatalf("familyValue over gauge series = %v, want 4", got)
	}
}

func TestFamilySampleCountAndSumAggregateHistogramSeries(t *testing.T) {
	families := map[string]*dto.MetricFamily{
		obs.Namespace + "_probe_latency_seconds": {
			Metric: []*dto.Metric{
				histogramMetric(5, 1.5, map[string]string{"streaming": "false"}),
				histogramMetric(7, 2.5, map[string]string{"streaming": "false"}),
				histogramMetric(100, 999, map[string]string{"streaming": "true"}),
			},
		},
	}
	if got := familySampleCount(families, "probe_latency_seconds", map[string]string{"streaming": "false"}); got != 12 {
		t.Fatalf("familySampleCount = %v, want 12", got)
	}
	if got := familySampleSum(families, "probe_latency_seconds", map[string]string{"streaming": "false"}); got != 4.0 {
		t.Fatalf("familySampleSum = %v, want 4.0", got)
	}
	if got := familySampleCount(families, "probe_latency_seconds", nil); got != 112 {
		t.Fatalf("familySampleCount with no label filter = %v, want the sum across every series (112)", got)
	}
}

// --- awaitReady: proven from both directions, since a harness wait helper
// that is wrong in either one produces a suite that is wrong in the same
// direction every single time it is used. ---

func TestAwaitReadySucceedsAfterGenuinelyPolling(t *testing.T) {
	var mu sync.Mutex
	var calls int
	const readyAt = 3
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n < readyAt {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	origInterval := readyPollInterval
	readyPollInterval = 5 * time.Millisecond
	t.Cleanup(func() { readyPollInterval = origInterval })

	adminAddr := strings.TrimPrefix(srv.URL, "http://")
	pe := &processExit{done: make(chan struct{})}
	out := &syncBuffer{}

	stub := &recordingTB{TB: t}
	awaitReady(stub, adminAddr, pe, out)

	if len(stub.fatalMessages) != 0 {
		t.Fatalf("awaitReady reported failure against a server that did become ready: %v", stub.fatalMessages)
	}
	mu.Lock()
	n := calls
	mu.Unlock()
	if n < readyAt {
		t.Fatalf("readyz was polled %d time(s), want at least %d: awaitReady must not have accepted an early 503 as ready", n, readyAt)
	}
}

func TestAwaitReadyFailsLoudlyWhenProcessExitsFirst(t *testing.T) {
	pe := &processExit{done: make(chan struct{})}
	pe.err = errors.New("exit status 1")
	close(pe.done)
	out := &syncBuffer{}
	out.Write([]byte("fatal: configuration:\nSRS_UPSTREAM_BASE_URL: is required\n"))

	stub := &recordingTB{TB: t}
	start := time.Now()
	// 127.0.0.1:1 is a real, always-closed low port: connecting to it fails
	// immediately rather than hanging, without depending on anything
	// actually listening there.
	awaitReady(stub, "127.0.0.1:1", pe, out)
	elapsed := time.Since(start)

	if len(stub.fatalMessages) != 1 {
		t.Fatalf("Fatalf calls = %d, want exactly 1; messages: %v", len(stub.fatalMessages), stub.fatalMessages)
	}
	if !strings.Contains(stub.fatalMessages[0], "exit status 1") {
		t.Fatalf("failure message %q does not mention the process's own exit error", stub.fatalMessages[0])
	}
	if !strings.Contains(stub.fatalMessages[0], "SRS_UPSTREAM_BASE_URL") {
		t.Fatalf("failure message %q does not embed the captured process output", stub.fatalMessages[0])
	}
	if elapsed > 2*time.Second {
		t.Fatalf("awaitReady took %s to notice the process had already exited, want it to return promptly rather than waiting out its own poll deadline", elapsed)
	}
}

func TestAwaitReadyTimesOutLoudlyWhenNeverReady(t *testing.T) {
	var mu sync.Mutex
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		calls++
		mu.Unlock()
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)

	origTimeout, origInterval := readyTimeout, readyPollInterval
	readyTimeout, readyPollInterval = 200*time.Millisecond, 10*time.Millisecond
	t.Cleanup(func() { readyTimeout, readyPollInterval = origTimeout, origInterval })

	adminAddr := strings.TrimPrefix(srv.URL, "http://")
	pe := &processExit{done: make(chan struct{})}
	out := &syncBuffer{}
	out.Write([]byte("server-still-running-marker"))

	stub := &recordingTB{TB: t}
	start := time.Now()
	awaitReady(stub, adminAddr, pe, out)
	elapsed := time.Since(start)

	if len(stub.fatalMessages) != 1 {
		t.Fatalf("Fatalf calls = %d, want exactly 1; messages: %v", len(stub.fatalMessages), stub.fatalMessages)
	}
	if !strings.Contains(stub.fatalMessages[0], "server-still-running-marker") {
		t.Fatalf("timeout failure message %q does not embed the captured process output", stub.fatalMessages[0])
	}
	if elapsed < readyTimeout {
		t.Fatalf("awaitReady returned after %s, before its own %s deadline elapsed", elapsed, readyTimeout)
	}
	// The slack above readyTimeout is generous for the same reason
	// TestRegisterStopEscalatesToSIGKILLWhenChildIgnoresTERM's own ceiling
	// is: observed scheduler jitter under -race -count=5 concurrent-package
	// pressure has reached several seconds, and the point here is to catch
	// awaitReady never returning, not to pin its exact latency.
	if elapsed > readyTimeout+15*time.Second {
		t.Fatalf("awaitReady took %s to time out against a %s deadline, want it bounded well above the deadline, not unbounded", elapsed, readyTimeout)
	}
	mu.Lock()
	n := calls
	mu.Unlock()
	if n < 2 {
		t.Fatalf("readyz was polled %d time(s) before the deadline, want more than one: this must be a real poll, not a single check", n)
	}
}

// TestAwaitReadyRequiresExactSuccessStatus pins readyOnce's own check to
// exactly 200, not merely "not the 503 a real /readyz answers while
// unready": a laxer check would treat a redirect, a 4xx from a misrouted
// proxy in front of the real listener, or any other non-503 code as if the
// server had actually reported itself ready.
func TestAwaitReadyRequiresExactSuccessStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(srv.Close)

	origTimeout, origInterval := readyTimeout, readyPollInterval
	readyTimeout, readyPollInterval = 200*time.Millisecond, 10*time.Millisecond
	t.Cleanup(func() { readyTimeout, readyPollInterval = origTimeout, origInterval })

	adminAddr := strings.TrimPrefix(srv.URL, "http://")
	pe := &processExit{done: make(chan struct{})}
	out := &syncBuffer{}

	stub := &recordingTB{TB: t}
	awaitReady(stub, adminAddr, pe, out)

	if len(stub.fatalMessages) != 1 {
		t.Fatalf("awaitReady against a 201 (neither the real 200 nor the real 503) Fatalf calls = %d, want exactly 1: a status check looser than exact-200 would accept this as ready", len(stub.fatalMessages))
	}
}

// --- registerStop: the graceful and the escalation path, proven
// separately so neither can be mistaken for the other. ---

// TestRegisterStopSendsSIGTERMAndReturnsPromptlyOnGracefulExit proves the
// graceful half of registerStop's contract with two independent checks, not
// one: a marker file only the script's own SIGTERM trap handler writes -
// something SIGKILL, which runs no userspace code at all, could never
// produce - and a bound on how quickly cleanup returned. Either check alone
// would pass a mutant that sent SIGKILL immediately instead of SIGTERM: a
// process killed outright dies just as fast as one that exits cleanly on
// its own signal.
func TestRegisterStopSendsSIGTERMAndReturnsPromptlyOnGracefulExit(t *testing.T) {
	dir := t.TempDir()
	ready := filepath.Join(dir, "trap-installed")
	marker := filepath.Join(dir, "term-received.marker")
	script := writeExecutable(t, dir, "graceful.sh", fmt.Sprintf(
		"#!/bin/sh\n%s\ntrap 'touch %q; exit 0' TERM\ntouch %q\nwhile :; do sleep 1; done\n",
		closeInheritedPipes, marker, ready))

	// killGrace is deliberately left at its real, unshortened default here
	// rather than shrunk the way the escalation test below shrinks it: a
	// shell's own trap-checking latency under real scheduler load is
	// nowhere near instant (observed up to several seconds under -race
	// -count=5 concurrent-package pressure), and a tight artificial ceiling
	// turned that ordinary jitter into a false failure. The full default
	// still catches the mutant this test exists for - registerStop always
	// waiting out killGrace regardless of pe.done - since that mutant makes
	// elapsed approximate killGrace exactly rather than track however long
	// the trap actually took to run.
	start := time.Now()
	t.Run("boot-and-stop", func(t *testing.T) {
		cmd, _, exited := bootProcess(t, script, os.Environ())
		// See TestRegisterStopEscalatesToSIGKILLWhenChildIgnoresTERM's own
		// comment: registerStop's cleanup sends SIGTERM the instant this
		// subtest returns, so the trap has to be confirmed installed first
		// or the signal can beat it there and terminate the child on the
		// ordinary default disposition instead of running the handler this
		// test means to observe.
		waitForFile(t, ready)
		registerStop(t, cmd, exited)
	})
	elapsed := time.Since(start)

	if elapsed >= killGrace {
		t.Fatalf("cleanup took %s, at or beyond the %s kill grace period: a child that exits on plain SIGTERM must not make the harness wait out the escalation timer", elapsed, killGrace)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("the child's own SIGTERM trap handler never ran (marker file missing: %v): registerStop must have sent SIGTERM, not skipped straight to SIGKILL", err)
	}
}

func TestRegisterStopEscalatesToSIGKILLWhenChildIgnoresTERM(t *testing.T) {
	// The trap is set on a loop, not on a single trailing "sleep 100": some
	// /bin/sh implementations tail-call exec their own process image into a
	// lone final simple command, and that exec can lose the shell's own
	// ignore disposition along the way. A loop is never the last simple
	// command syntactically, so it is never a candidate for that
	// optimization, and the ignored disposition demonstrably survives every
	// child sleep it forks. The touch call marks the moment the trap has
	// actually been installed - the test waits on that file, not on a
	// sleep, before it lets registerStop's own cleanup send SIGTERM, since
	// a signal that arrives before the child has executed its own trap
	// statement would still terminate it under the ordinary default
	// disposition and prove nothing about the escalation path this test
	// exists to cover.
	dir := t.TempDir()
	marker := filepath.Join(dir, "trap-installed")
	script := writeExecutable(t, dir, "stubborn.sh", fmt.Sprintf(
		"#!/bin/sh\n%s\ntrap '' TERM\ntouch %q\nwhile :; do sleep 1; done\n",
		closeInheritedPipes, marker))

	origGrace := killGrace
	killGrace = 300 * time.Millisecond
	t.Cleanup(func() { killGrace = origGrace })

	var cmd *exec.Cmd
	start := time.Now()
	t.Run("boot-and-stop", func(t *testing.T) {
		var pe *processExit
		cmd, _, pe = bootProcess(t, script, os.Environ())
		waitForFile(t, marker)
		registerStop(t, cmd, pe)
	})
	elapsed := time.Since(start)

	if elapsed < killGrace {
		t.Fatalf("cleanup took only %s against a child that ignores SIGTERM, want at least the %s kill grace period before escalating", elapsed, killGrace)
	}
	// The slack above killGrace is generous - observed scheduler jitter
	// under -race -count=5 concurrent-package pressure has reached several
	// seconds on its own - since the point of this ceiling is to catch
	// cleanup never returning at all, not to pin down exactly how fast a
	// forced SIGKILL is reaped.
	if elapsed > killGrace+15*time.Second {
		t.Fatalf("cleanup took %s to escalate to SIGKILL after a %s grace period, want it bounded well above the deadline, not unbounded", elapsed, killGrace)
	}
	// registerStop's own cleanup must not return until the SIGKILL it sent
	// has actually been reaped - the escalation path's own counterpart of
	// the graceful test's marker-file check above. A killed process dies
	// about as fast as a well-behaved one exiting on its own, so nothing
	// about elapsed wall time alone would ever notice cleanup returning one
	// statement too early, before cmd.Wait had actually completed.
	if cmd.ProcessState == nil {
		t.Fatal("the child process was not confirmed reaped before registerStop's own cleanup returned: cleanup must wait for the SIGKILL to actually take effect, not merely send it")
	}
}

// --- runSuite ---

func TestRunSuitePassesBaseURLAPIKeyAndHonorsDir(t *testing.T) {
	dir := t.TempDir()
	h := &harness{BaseURL: "http://example.invalid:4711", Token: "probe-token-xyz"}

	h.runSuite(t, "probe", dir, "sh", "-c", `printf '%s\n%s\n' "$SRS_BASE_URL" "$SRS_API_KEY" > captured.txt; echo wrote captured.txt`)

	got, err := os.ReadFile(filepath.Join(dir, "captured.txt"))
	if err != nil {
		t.Fatalf("read captured.txt: %v (runSuite must have run its command inside dir)", err)
	}
	want := h.BaseURL + "\n" + h.Token + "\n"
	if string(got) != want {
		t.Fatalf("child observed SRS_BASE_URL/SRS_API_KEY = %q, want %q", got, want)
	}
}

func TestRunSuiteFailsLoudlyWhenTheCommandCannotStart(t *testing.T) {
	h := &harness{BaseURL: "http://example.invalid", Token: "t"}
	missing := filepath.Join(t.TempDir(), "does-not-exist-command")

	stub := &recordingTB{TB: t}
	h.runSuite(stub, "probe", t.TempDir(), missing)

	if len(stub.fatalMessages) != 1 {
		t.Fatalf("Fatalf calls = %d, want exactly 1; messages: %v", len(stub.fatalMessages), stub.fatalMessages)
	}
	msg := stub.fatalMessages[0]
	if !strings.Contains(msg, "probe") {
		t.Fatalf("failure message %q does not name the suite (%q)", msg, "probe")
	}
	if !strings.Contains(msg, missing) {
		t.Fatalf("failure message %q does not name the command that could not start (%q)", msg, missing)
	}
}

func TestRunSuiteFailsLoudlyOnNonZeroExit(t *testing.T) {
	h := &harness{BaseURL: "http://example.invalid", Token: "t"}

	stub := &recordingTB{TB: t}
	h.runSuite(stub, "probe", t.TempDir(), "sh", "-c", "echo diagnostic-output-marker; exit 7")

	if len(stub.fatalMessages) != 1 {
		t.Fatalf("Fatalf calls = %d, want exactly 1; messages: %v", len(stub.fatalMessages), stub.fatalMessages)
	}
	msg := stub.fatalMessages[0]
	if !strings.Contains(msg, "exit status 7") {
		t.Fatalf("failure message %q does not name the exit status", msg)
	}
	if !strings.Contains(msg, "diagnostic-output-marker") {
		t.Fatalf("failure message %q does not embed the command's own output", msg)
	}
}

func TestRunSuiteFailsLoudlyWhenOutputIsEmptyEvenOnExitZero(t *testing.T) {
	cases := []struct {
		name   string
		script string
	}{
		{"truly empty output", "true"},
		{"whitespace-only output", "echo"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := &harness{BaseURL: "http://example.invalid", Token: "t"}
			stub := &recordingTB{TB: t}
			h.runSuite(stub, "probe", t.TempDir(), "sh", "-c", c.script)

			if len(stub.fatalMessages) != 1 {
				t.Fatalf("Fatalf calls = %d, want exactly 1; messages: %v", len(stub.fatalMessages), stub.fatalMessages)
			}
			msg := stub.fatalMessages[0]
			if !strings.Contains(msg, "no output") {
				t.Fatalf("failure message %q does not say the suite produced no output", msg)
			}
			if strings.Contains(msg, "exit status") {
				t.Fatalf("failure message %q reads like a non-zero exit failure, not the dedicated no-output check: exit code was 0", msg)
			}
		})
	}
}

func TestRunSuiteRequiresAtLeastOneArgv(t *testing.T) {
	h := &harness{BaseURL: "http://example.invalid", Token: "t"}
	stub := &recordingTB{TB: t}
	h.runSuite(stub, "probe", t.TempDir())

	if len(stub.fatalMessages) != 1 {
		t.Fatalf("Fatalf calls = %d, want exactly 1; messages: %v", len(stub.fatalMessages), stub.fatalMessages)
	}
	msg := stub.fatalMessages[0]
	if !strings.Contains(msg, "probe") {
		t.Fatalf("failure message %q does not name the suite (%q)", msg, "probe")
	}
	if !strings.Contains(msg, "no command given") {
		t.Fatalf("failure message %q does not say no command was given", msg)
	}
}

// --- startHarness: the real binary, end to end. ---

// TestStartHarnessBootsRealBinaryEndToEnd is this file's own positive-path
// proof, and the one test named to satisfy `-run Harness`: a real,
// standalone server process actually enforces SRS_AUTH_MODE=static,
// actually forwards a caller's bearer to the fake upstream under
// SRS_UPSTREAM_API_KEY_MODE=passthrough, actually exposes its own metrics
// in a form scrape/familyValue/familySampleCount/familySampleSum can read
// back, and runSuite actually reaches that same running server through the
// environment it was handed - the whole chain later client-driving suites
// will build on, proven together against the real path rather than a
// stand-in for it.
func TestStartHarnessBootsRealBinaryEndToEnd(t *testing.T) {
	h := startHarness(t)

	if h.BaseURL == "" || h.AdminURL == "" {
		t.Fatalf("startHarness returned empty URLs: BaseURL=%q AdminURL=%q", h.BaseURL, h.AdminURL)
	}
	if h.Token != acceptanceToken {
		t.Fatalf("harness.Token = %q, want %q", h.Token, acceptanceToken)
	}
	if h.Upstream == nil {
		t.Fatal("harness.Upstream is nil")
	}

	if got := doGet(t, h.AdminURL+"/healthz"); got != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want %d", got, http.StatusOK)
	}
	if got := doGet(t, h.AdminURL+"/readyz"); got != http.StatusOK {
		t.Fatalf("GET /readyz status = %d, want %d (startHarness already reported readiness, so this must still hold)", got, http.StatusOK)
	}

	if status, body := doPost(t, h.BaseURL+"/v1/responses", "", createTurnBody(fakeupstream.ModelText)); status != http.StatusUnauthorized {
		t.Fatalf("create without a bearer status = %d, want %d (body=%s): SRS_AUTH_MODE=static must actually be enforced", status, http.StatusUnauthorized, body)
	}

	before := h.scrape(t)
	beforeRequests := familyValue(before, "requests_total", map[string]string{"code": "200"})
	beforeUpstreamCount := familySampleCount(before, "upstream_latency_seconds", map[string]string{"streaming": "false"})
	beforeUpstreamSum := familySampleSum(before, "upstream_latency_seconds", map[string]string{"streaming": "false"})

	const turns = 2
	for i := 0; i < turns; i++ {
		status, body := doPost(t, h.BaseURL+"/v1/responses", h.Token, createTurnBody(fakeupstream.ModelText))
		if status != http.StatusOK {
			t.Fatalf("turn %d: create status = %d, want %d (body=%s)", i, status, http.StatusOK, body)
		}
	}

	if got := h.Upstream.RequestCount(); got != turns {
		t.Fatalf("fake upstream RequestCount() = %d, want exactly %d: harness.Upstream must be the very instance the running process is configured against", got, turns)
	}
	last, ok := h.Upstream.LastRequest()
	if !ok {
		t.Fatal("fake upstream LastRequest() reports no request, contradicting a nonzero RequestCount")
	}
	if want := "Bearer " + acceptanceToken; last.Auth != want {
		t.Fatalf("upstream Authorization = %q, want %q: SRS_UPSTREAM_API_KEY_MODE=passthrough must forward the caller's own bearer", last.Auth, want)
	}

	after := h.scrape(t)
	afterRequests := familyValue(after, "requests_total", map[string]string{"code": "200"})
	if got, want := afterRequests-beforeRequests, float64(turns); got != want {
		t.Fatalf("requests_total{code=200} increased by %v, want exactly %v", got, want)
	}
	afterUpstreamCount := familySampleCount(after, "upstream_latency_seconds", map[string]string{"streaming": "false"})
	if got, want := afterUpstreamCount-beforeUpstreamCount, uint64(turns); got != want {
		t.Fatalf("upstream_latency_seconds{streaming=false} sample count increased by %d, want exactly %d", got, want)
	}
	afterUpstreamSum := familySampleSum(after, "upstream_latency_seconds", map[string]string{"streaming": "false"})
	if afterUpstreamSum <= beforeUpstreamSum {
		t.Fatalf("upstream_latency_seconds{streaming=false} sample sum did not increase (%v -> %v): scrape/familySampleSum must be observing a real, live latency histogram", beforeUpstreamSum, afterUpstreamSum)
	}

	dir := t.TempDir()
	h.runSuite(t, "smoke", dir, "sh", "-c", `printf '%s' "$SRS_BASE_URL" > url.txt; echo wrote url.txt`)
	got, err := os.ReadFile(filepath.Join(dir, "url.txt"))
	if err != nil {
		t.Fatalf("read url.txt written by runSuite's own child: %v", err)
	}
	if string(got) != h.BaseURL {
		t.Fatalf("runSuite's child observed SRS_BASE_URL = %q, want %q", got, h.BaseURL)
	}
}

// TestStartHarnessCleansUpChildProcessOnTestEnd proves the specific
// hazard a harness that boots a real process exists to rule out: a child
// still running after the test that started it has already finished.
// startHarness runs inside its own subtest so its t.Cleanup fires the
// moment that subtest ends, well before this test itself observes
// anything; ProcessState is set by the standard library exactly once
// cmd.Wait has returned, which registerStop's own cleanup already blocked
// on before that subtest was allowed to finish, so a nil ProcessState here
// could only mean the process is still running.
func TestStartHarnessCleansUpChildProcessOnTestEnd(t *testing.T) {
	var h *harness
	t.Run("boot", func(t *testing.T) {
		h = startHarness(t)
	})

	// The subtest above owns the only assignment to h, and it fails rather
	// than returns when the server never becomes ready. Dereferencing a nil
	// h here would replace that readable failure with a segfault, hiding the
	// startup output the boot subtest already reported.
	if h == nil {
		t.Fatal("the boot subtest did not produce a harness, so its own failure above is the real one to read")
	}
	if h.cmd.ProcessState == nil {
		t.Fatal("the acceptance server process is still running after the subtest that started it has already ended and run its cleanup: registerStop's SIGTERM/kill cleanup did not actually terminate it")
	}
	t.Logf("child process exited as expected once its owning subtest ended: %s", h.cmd.ProcessState)
}

// TestStartHarnessSurfacesAPortConflictLoudly proves the other named
// process failure mode: a port the server was told to use was already
// taken. held is never released until this test's own cleanup, so the real
// server's own net.Listen for its public API address is guaranteed to hit
// EADDRINUSE rather than racing anything else on the machine for it - the
// one deterministic way to produce this exact failure on demand.
//
// registerStop is exercised here in exactly the order startHarness itself
// calls it - registered before awaitReady runs, not tested through
// awaitReady alone - because that composition, and only that composition,
// used to deadlock: awaitReady's own early-exit branch and registerStop's
// own cleanup read from the same single-buffered channel, so whichever one
// reached it first left the other blocked forever. Driving awaitReady in
// isolation (this test's own earlier shape) proved the failure message was
// right while never noticing that booting the real harness this way could
// hang for the entire test timeout instead. killGrace is deliberately left
// at its real, unshortened default: the point is to prove the harness never
// enters that grace period at all when the process is already dead, not
// merely that it gives up quickly under a shortened one.
func TestStartHarnessSurfacesAPortConflictLoudly(t *testing.T) {
	binary := resolveBinary(t)

	fake := fakeupstream.Default()
	upstreamServer := httptest.NewServer(fake)
	t.Cleanup(func() {
		fake.Close()
		upstreamServer.Close()
	})

	held, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve a port to hold open: %v", err)
	}
	t.Cleanup(func() { _ = held.Close() })
	apiAddr := held.Addr().String()

	_, adminAddr := reserveTwoPorts(t)
	env := buildServerEnv(apiAddr, adminAddr, upstreamServer.URL, "")

	origTimeout, origInterval := readyTimeout, readyPollInterval
	readyTimeout, readyPollInterval = 5*time.Second, 20*time.Millisecond
	t.Cleanup(func() { readyTimeout, readyPollInterval = origTimeout, origInterval })

	var fatalMessages []string
	var out *syncBuffer
	start := time.Now()
	t.Run("boot-register-await", func(t *testing.T) {
		var cmd *exec.Cmd
		var pe *processExit
		cmd, out, pe = bootProcess(t, binary, env)
		registerStop(t, cmd, pe)

		stub := &recordingTB{TB: t}
		awaitReady(stub, adminAddr, pe, out)
		fatalMessages = stub.fatalMessages
	})
	elapsed := time.Since(start)

	if len(fatalMessages) != 1 {
		t.Fatalf("Fatalf calls = %d, want exactly 1; messages: %v", len(fatalMessages), fatalMessages)
	}
	if !strings.Contains(fatalMessages[0], "already in use") {
		t.Fatalf("failure message %q does not surface the real port-conflict error from the process's own output; got combined output:\n%s", fatalMessages[0], out.String())
	}

	// Before the processExit fix, this exact composition hung right here
	// until the outer `go test -timeout` killed the whole binary: cleanup
	// burned the real killGrace waiting for a value that could never arrive
	// again, then blocked forever on a second receive after killing an
	// already-dead process. This bound sits well below the real killGrace
	// to prove that grace period is never even entered, not just that
	// cleanup eventually gives up; the slack above what a healthy machine
	// needs (well under a second) matches the other timing bounds in this
	// file, set generously for the same observed scheduler jitter under
	// -race -count=5 concurrent-package pressure.
	const bound = 15 * time.Second
	if elapsed > bound {
		t.Fatalf("boot+register+await+cleanup for a port conflict took %s, want it bounded well under %s (real killGrace=%s): registerStop's cleanup must not wait out killGrace, let alone hang, against an already-dead process", elapsed, bound, killGrace)
	}
}

// --- pythonEnv, TestOpenAIPythonSDK: the real OpenAI Python SDK, driven
// against this server's own compiled binary. ---

// openAIPythonPinEnv names the escape hatch that lets a developer or CI pin
// (or bump) the openai package version pythonEnv installs, independent of
// editing this file.
const openAIPythonPinEnv = "SRS_ACCEPTANCE_OPENAI_PYTHON"

// defaultOpenAIPythonVersion is the openai package version pythonEnv
// installs when openAIPythonPinEnv is unset. It must be a version that
// actually resolves on the package index: an unpublished pin makes the whole
// acceptance target fail at bootstrap on a clean machine, which reads as a
// broken service rather than a bad constant.
const defaultOpenAIPythonVersion = "2.48.0"

// pythonBootstrapTimeout bounds venv creation and the pip install pythonEnv
// runs: long enough for a cold pip cache to resolve and download a real
// wheel, short enough that an unreachable package index fails this test long
// before the surrounding `go test -timeout` would, with a message naming the
// command that actually hung rather than a bare deadline.
const pythonBootstrapTimeout = 5 * time.Minute

// pythonEnv provisions an isolated Python virtual environment in t.TempDir()
// with exactly one package installed - the pinned openai SDK - and returns
// the path to that venv's own python interpreter.
//
// This exists so a missing interpreter, a venv module that failed to
// bootstrap, or a package version that could not be installed each fail
// here, loudly and by name, rather than resurfacing later as an import
// error inside responses_suite.py that a generic exit-code-and-output check
// (runSuite's own contract) cannot tell apart from a real assertion
// failure. A stray, pre-existing "openai" on whatever interpreter happened
// to be on PATH would be worse than either: it would let this suite run
// against a version nobody chose and nobody pinned, so every install here
// starts from a fresh venv rather than trusting an ambient one.
func pythonEnv(t testing.TB) string {
	t.Helper()

	const python = "python3"
	if _, err := exec.LookPath(python); err != nil {
		t.Fatalf("pythonEnv: %s not found on PATH: %v; a Python 3 interpreter is required to run the OpenAI SDK acceptance suite", python, err)
		return ""
	}

	ctx, cancel := context.WithTimeout(context.Background(), pythonBootstrapTimeout)
	defer cancel()

	venvDir := filepath.Join(t.TempDir(), "openai-sdk-venv")
	createCmd := exec.CommandContext(ctx, python, "-m", "venv", venvDir)
	if out, err := createCmd.CombinedOutput(); err != nil {
		t.Fatalf("pythonEnv: %s -m venv %s failed: %v; combined output:\n%s", python, venvDir, err, out)
		return ""
	}

	venvPython := filepath.Join(venvDir, "bin", "python3")
	if _, err := os.Stat(venvPython); err != nil {
		t.Fatalf("pythonEnv: venv at %s did not produce the expected interpreter at %s: %v", venvDir, venvPython, err)
		return ""
	}

	version := os.Getenv(openAIPythonPinEnv)
	if version == "" {
		version = defaultOpenAIPythonVersion
	}
	pin := "openai==" + version

	installCmd := exec.CommandContext(ctx, venvPython, "-m", "pip", "install", "--disable-pip-version-check", pin)
	if out, err := installCmd.CombinedOutput(); err != nil {
		t.Fatalf("pythonEnv: %s -m pip install %s failed: %v; set %s to an openai version actually published for this Python, or check network access to the package index; combined output:\n%s",
			venvPython, pin, err, openAIPythonPinEnv, out)
		return ""
	}

	return venvPython
}

// TestOpenAIPythonSDK drives the real, unmodified OpenAI Python SDK against
// this server's own compiled binary. Every other suite in this package
// exercises the HTTP contract directly; this one exists because a contract
// this server implements correctly by every direct HTTP measure can still be
// unusable to the one client this whole project is built for, the moment
// that client's own parser rejects a shape none of those direct checks would
// ever construct.
func TestOpenAIPythonSDK(t *testing.T) {
	python := pythonEnv(t)
	h := startHarness(t)

	suiteDir := filepath.Join(moduleRoot(t), "test", "acceptance", "python")
	h.runSuite(t, "openai-python-sdk", suiteDir, python, "responses_suite.py")
}

// --- nodeEnv, TestOpenAINodeSDK: the real OpenAI Node SDK, driven against
// this server's own compiled binary. A JavaScript client parses a stream
// and surfaces an error differently enough from Python's that a suite
// proving only the Python SDK works leaves that whole axis unchecked. ---

// openAINodePinEnv names the escape hatch that lets a developer or CI pin
// (or bump) the openai package version nodeEnv installs, independent of
// editing this file.
const openAINodePinEnv = "SRS_ACCEPTANCE_OPENAI_NODE"

// defaultOpenAINodeVersion is the openai package version nodeEnv installs
// when openAINodePinEnv is unset. It must be a version that actually
// resolves on the package registry: an unpublished pin makes the whole
// acceptance target fail at bootstrap on a clean machine, which reads as a
// broken service rather than a bad constant.
const defaultOpenAINodeVersion = "7.4.0"

// nodeBootstrapTimeout bounds the npm install nodeEnv runs: long enough for
// a cold npm cache to resolve and download a real package, short enough
// that an unreachable registry fails this test long before the surrounding
// `go test -timeout` would, with a message naming the command that
// actually hung rather than a bare deadline.
const nodeBootstrapTimeout = 5 * time.Minute

// nodeSuiteFiles are copied verbatim from test/acceptance/node into the
// isolated directory nodeEnv provisions: the suite itself and the manifest
// npm needs present in that directory before it will install anything
// into it.
var nodeSuiteFiles = []string{"package.json", "responses_suite.mjs"}

// nodeEnv provisions an isolated directory in t.TempDir() carrying this
// suite's own package.json and responses_suite.mjs plus exactly one
// installed package - the pinned openai SDK - and returns that directory's
// path.
//
// This exists so a missing node or npm binary, or a package version that
// could not be installed, each fail here, loudly and by name, rather than
// resurfacing later as an import error inside responses_suite.mjs that a
// generic exit-code-and-output check (runSuite's own contract) cannot tell
// apart from a real assertion failure. A stray, pre-existing "openai" on
// whatever node_modules happened to be resolvable from an ambient
// directory would be worse than either: it would let this suite run
// against a version nobody chose and nobody pinned, so every install here
// targets a directory that starts out with nothing in it but these two
// files.
func nodeEnv(t testing.TB) string {
	t.Helper()

	const node = "node"
	if _, err := exec.LookPath(node); err != nil {
		t.Fatalf("nodeEnv: %s not found on PATH: %v; a Node.js runtime is required to run the OpenAI SDK acceptance suite", node, err)
		return ""
	}
	const npm = "npm"
	if _, err := exec.LookPath(npm); err != nil {
		t.Fatalf("nodeEnv: %s not found on PATH: %v; npm is required to install the pinned openai SDK", npm, err)
		return ""
	}

	dir := filepath.Join(t.TempDir(), "openai-sdk-node")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("nodeEnv: create %s: %v", dir, err)
		return ""
	}

	srcDir := filepath.Join(moduleRoot(t), "test", "acceptance", "node")
	for _, name := range nodeSuiteFiles {
		src := filepath.Join(srcDir, name)
		data, err := os.ReadFile(src)
		if err != nil {
			t.Fatalf("nodeEnv: read %s: %v", src, err)
			return ""
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			t.Fatalf("nodeEnv: write %s into %s: %v", name, dir, err)
			return ""
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), nodeBootstrapTimeout)
	defer cancel()

	version := os.Getenv(openAINodePinEnv)
	if version == "" {
		version = defaultOpenAINodeVersion
	}
	pin := "openai@" + version

	installCmd := exec.CommandContext(ctx, npm, "install", "--no-audit", "--no-fund", pin)
	installCmd.Dir = dir
	if out, err := installCmd.CombinedOutput(); err != nil {
		t.Fatalf("nodeEnv: %s install %s failed: %v; set %s to an openai version actually published on the package registry, or check network access to it; combined output:\n%s",
			npm, pin, err, openAINodePinEnv, out)
		return ""
	}

	return dir
}

// TestOpenAINodeSDK drives the real, unmodified OpenAI Node SDK against
// this server's own compiled binary, the same way TestOpenAIPythonSDK does
// for Python.
func TestOpenAINodeSDK(t *testing.T) {
	nodeDir := nodeEnv(t)
	h := startHarness(t)

	h.runSuite(t, "openai-node-sdk", nodeDir, "node", "responses_suite.mjs")
}
