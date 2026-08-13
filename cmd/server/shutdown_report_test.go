package main

import (
	"testing"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/obs/obstest"
)

// shutdownDeadlineLabels names the one series stream_terminations_total
// gets under a drain-deadline abandonment, out of the several reasons that
// counter tracks - reportAbandonedWork must move exactly this series, never
// client_disconnect or any of its siblings.
func shutdownDeadlineLabels() map[string]string {
	return map[string]string{"reason": obs.TerminationShutdownDeadline}
}

// TestReportAbandonedWorkMovesNothingWhenNothingWasAbandoned is the
// baseline every case below is checked against: a drain that finished
// clean, both counts at zero, must leave every counter this function can
// touch exactly where it found them - not merely "did not error."
func TestReportAbandonedWorkMovesNothingWhenNothingWasAbandoned(t *testing.T) {
	streamsBefore := obstest.CounterValue(t, "streams_unterminated_total", nil)
	terminationsBefore := obstest.CounterValue(t, "stream_terminations_total", shutdownDeadlineLabels())
	persistBefore := obstest.CounterValue(t, "persist_abandoned_total", nil)

	reportAbandonedWork(discardLog(), 0, 0)

	if got := obstest.CounterValue(t, "streams_unterminated_total", nil); got != streamsBefore {
		t.Fatalf("streams_unterminated_total moved with 0 abandoned streams: %v -> %v", streamsBefore, got)
	}
	if got := obstest.CounterValue(t, "stream_terminations_total", shutdownDeadlineLabels()); got != terminationsBefore {
		t.Fatalf("stream_terminations_total{reason=shutdown_deadline} moved with 0 abandoned streams: %v -> %v", terminationsBefore, got)
	}
	if got := obstest.CounterValue(t, "persist_abandoned_total", nil); got != persistBefore {
		t.Fatalf("persist_abandoned_total moved with 0 abandoned persistence goroutines: %v -> %v", persistBefore, got)
	}
}

// TestReportAbandonedWorkCountsAbandonedStreamsExactly proves the streams
// branch moves both of its own counters by exactly the given count, and
// leaves persist_abandoned_total - the other branch's own counter -
// untouched, so a mutant that let the two branches bleed into each other
// still fails here.
func TestReportAbandonedWorkCountsAbandonedStreamsExactly(t *testing.T) {
	const abandonedStreams = 3
	streamsBefore := obstest.CounterValue(t, "streams_unterminated_total", nil)
	terminationsBefore := obstest.CounterValue(t, "stream_terminations_total", shutdownDeadlineLabels())
	persistBefore := obstest.CounterValue(t, "persist_abandoned_total", nil)

	reportAbandonedWork(discardLog(), abandonedStreams, 0)

	if got := obstest.CounterValue(t, "streams_unterminated_total", nil); got != streamsBefore+abandonedStreams {
		t.Fatalf("streams_unterminated_total = %v, want %v", got, streamsBefore+abandonedStreams)
	}
	if got := obstest.CounterValue(t, "stream_terminations_total", shutdownDeadlineLabels()); got != terminationsBefore+abandonedStreams {
		t.Fatalf("stream_terminations_total{reason=shutdown_deadline} = %v, want %v", got, terminationsBefore+abandonedStreams)
	}
	if got := obstest.CounterValue(t, "persist_abandoned_total", nil); got != persistBefore {
		t.Fatalf("persist_abandoned_total moved on an abandoned-streams-only call: %v -> %v", persistBefore, got)
	}
}

// TestReportAbandonedWorkCountsAbandonedPersistenceExactly is the streams
// test's mirror image: the persistence branch moves persist_abandoned_total
// by exactly the given count and leaves both stream counters untouched.
func TestReportAbandonedWorkCountsAbandonedPersistenceExactly(t *testing.T) {
	const abandonedPersist = 2
	streamsBefore := obstest.CounterValue(t, "streams_unterminated_total", nil)
	terminationsBefore := obstest.CounterValue(t, "stream_terminations_total", shutdownDeadlineLabels())
	persistBefore := obstest.CounterValue(t, "persist_abandoned_total", nil)

	reportAbandonedWork(discardLog(), 0, abandonedPersist)

	if got := obstest.CounterValue(t, "persist_abandoned_total", nil); got != persistBefore+abandonedPersist {
		t.Fatalf("persist_abandoned_total = %v, want %v", got, persistBefore+abandonedPersist)
	}
	if got := obstest.CounterValue(t, "streams_unterminated_total", nil); got != streamsBefore {
		t.Fatalf("streams_unterminated_total moved on an abandoned-persistence-only call: %v -> %v", streamsBefore, got)
	}
	if got := obstest.CounterValue(t, "stream_terminations_total", shutdownDeadlineLabels()); got != terminationsBefore {
		t.Fatalf("stream_terminations_total{reason=shutdown_deadline} moved on an abandoned-persistence-only call: %v -> %v", terminationsBefore, got)
	}
}

// TestReportAbandonedWorkCountsBothBranchesIndependently proves the two
// branches are not exclusive of each other - an if/else in place of two
// independent ifs would still pass every test above (each calls with only
// one count nonzero) while under-reporting the moment a real drain
// abandons both a stream and a persistence goroutine at once, which is the
// ordinary shape of a rollout that overruns its deadline, not a rare edge
// case.
func TestReportAbandonedWorkCountsBothBranchesIndependently(t *testing.T) {
	const abandonedStreams, abandonedPersist = 4, 5
	streamsBefore := obstest.CounterValue(t, "streams_unterminated_total", nil)
	terminationsBefore := obstest.CounterValue(t, "stream_terminations_total", shutdownDeadlineLabels())
	persistBefore := obstest.CounterValue(t, "persist_abandoned_total", nil)

	reportAbandonedWork(discardLog(), abandonedStreams, abandonedPersist)

	if got := obstest.CounterValue(t, "streams_unterminated_total", nil); got != streamsBefore+abandonedStreams {
		t.Fatalf("streams_unterminated_total = %v, want %v", got, streamsBefore+abandonedStreams)
	}
	if got := obstest.CounterValue(t, "stream_terminations_total", shutdownDeadlineLabels()); got != terminationsBefore+abandonedStreams {
		t.Fatalf("stream_terminations_total{reason=shutdown_deadline} = %v, want %v", got, terminationsBefore+abandonedStreams)
	}
	if got := obstest.CounterValue(t, "persist_abandoned_total", nil); got != persistBefore+abandonedPersist {
		t.Fatalf("persist_abandoned_total = %v, want %v", got, persistBefore+abandonedPersist)
	}
}
