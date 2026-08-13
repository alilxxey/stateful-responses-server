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

// abandonedCounters snapshots every counter reportAbandonedWork can touch,
// so each test below can assert both "moved by the right amount" and "left
// everything else untouched" from one baseline read.
type abandonedCounters struct {
	streams      float64
	terminations float64
	persist      float64
	jobs         float64
}

func readAbandonedCounters(t *testing.T) abandonedCounters {
	t.Helper()
	return abandonedCounters{
		streams:      obstest.CounterValue(t, "streams_unterminated_total", nil),
		terminations: obstest.CounterValue(t, "stream_terminations_total", shutdownDeadlineLabels()),
		persist:      obstest.CounterValue(t, "persist_abandoned_total", nil),
		jobs:         obstest.CounterValue(t, "jobs_abandoned_total", nil),
	}
}

// TestReportAbandonedWorkMovesNothingWhenNothingWasAbandoned is the
// baseline every case below is checked against: a drain that finished
// clean, all three counts at zero, must leave every counter this function
// can touch exactly where it found them - not merely "did not error."
func TestReportAbandonedWorkMovesNothingWhenNothingWasAbandoned(t *testing.T) {
	before := readAbandonedCounters(t)

	reportAbandonedWork(discardLog(), 0, 0, 0)

	after := readAbandonedCounters(t)
	if after != before {
		t.Fatalf("counters moved with all three counts at 0: %+v -> %+v", before, after)
	}
}

// TestReportAbandonedWorkCountsAbandonedStreamsExactly proves the streams
// branch moves both of its own counters by exactly the given count, and
// leaves the other two branches' own counters untouched, so a mutant that
// let the branches bleed into each other still fails here.
func TestReportAbandonedWorkCountsAbandonedStreamsExactly(t *testing.T) {
	const abandonedStreams = 3
	before := readAbandonedCounters(t)

	reportAbandonedWork(discardLog(), abandonedStreams, 0, 0)

	after := readAbandonedCounters(t)
	if after.streams != before.streams+abandonedStreams {
		t.Fatalf("streams_unterminated_total = %v, want %v", after.streams, before.streams+abandonedStreams)
	}
	if after.terminations != before.terminations+abandonedStreams {
		t.Fatalf("stream_terminations_total{reason=shutdown_deadline} = %v, want %v", after.terminations, before.terminations+abandonedStreams)
	}
	if after.persist != before.persist {
		t.Fatalf("persist_abandoned_total moved on an abandoned-streams-only call: %v -> %v", before.persist, after.persist)
	}
	if after.jobs != before.jobs {
		t.Fatalf("jobs_abandoned_total moved on an abandoned-streams-only call: %v -> %v", before.jobs, after.jobs)
	}
}

// TestReportAbandonedWorkCountsAbandonedPersistenceExactly is the streams
// test's mirror image: the persistence branch moves persist_abandoned_total
// by exactly the given count and leaves the other two branches untouched.
func TestReportAbandonedWorkCountsAbandonedPersistenceExactly(t *testing.T) {
	const abandonedPersist = 2
	before := readAbandonedCounters(t)

	reportAbandonedWork(discardLog(), 0, abandonedPersist, 0)

	after := readAbandonedCounters(t)
	if after.persist != before.persist+abandonedPersist {
		t.Fatalf("persist_abandoned_total = %v, want %v", after.persist, before.persist+abandonedPersist)
	}
	if after.streams != before.streams {
		t.Fatalf("streams_unterminated_total moved on an abandoned-persistence-only call: %v -> %v", before.streams, after.streams)
	}
	if after.terminations != before.terminations {
		t.Fatalf("stream_terminations_total{reason=shutdown_deadline} moved on an abandoned-persistence-only call: %v -> %v", before.terminations, after.terminations)
	}
	if after.jobs != before.jobs {
		t.Fatalf("jobs_abandoned_total moved on an abandoned-persistence-only call: %v -> %v", before.jobs, after.jobs)
	}
}

// TestReportAbandonedWorkCountsAbandonedJobsExactly is the third branch's
// own version of the same proof: jobs_abandoned_total moves by exactly the
// given count and leaves the stream and persistence counters untouched.
func TestReportAbandonedWorkCountsAbandonedJobsExactly(t *testing.T) {
	const abandonedJobs = 7
	before := readAbandonedCounters(t)

	reportAbandonedWork(discardLog(), 0, 0, abandonedJobs)

	after := readAbandonedCounters(t)
	if after.jobs != before.jobs+abandonedJobs {
		t.Fatalf("jobs_abandoned_total = %v, want %v", after.jobs, before.jobs+abandonedJobs)
	}
	if after.streams != before.streams {
		t.Fatalf("streams_unterminated_total moved on an abandoned-jobs-only call: %v -> %v", before.streams, after.streams)
	}
	if after.terminations != before.terminations {
		t.Fatalf("stream_terminations_total{reason=shutdown_deadline} moved on an abandoned-jobs-only call: %v -> %v", before.terminations, after.terminations)
	}
	if after.persist != before.persist {
		t.Fatalf("persist_abandoned_total moved on an abandoned-jobs-only call: %v -> %v", before.persist, after.persist)
	}
}

// TestReportAbandonedWorkCountsAllBranchesIndependently proves the three
// branches are not exclusive of each other - an if/else-if chain in place
// of three independent ifs would still pass every test above (each calls
// with only one count nonzero) while under-reporting the moment a real
// drain abandons more than one kind of work at once, which is the ordinary
// shape of a rollout that overruns its deadline, not a rare edge case.
func TestReportAbandonedWorkCountsAllBranchesIndependently(t *testing.T) {
	const abandonedStreams, abandonedPersist, abandonedJobs = 4, 5, 6
	before := readAbandonedCounters(t)

	reportAbandonedWork(discardLog(), abandonedStreams, abandonedPersist, abandonedJobs)

	after := readAbandonedCounters(t)
	if after.streams != before.streams+abandonedStreams {
		t.Fatalf("streams_unterminated_total = %v, want %v", after.streams, before.streams+abandonedStreams)
	}
	if after.terminations != before.terminations+abandonedStreams {
		t.Fatalf("stream_terminations_total{reason=shutdown_deadline} = %v, want %v", after.terminations, before.terminations+abandonedStreams)
	}
	if after.persist != before.persist+abandonedPersist {
		t.Fatalf("persist_abandoned_total = %v, want %v", after.persist, before.persist+abandonedPersist)
	}
	if after.jobs != before.jobs+abandonedJobs {
		t.Fatalf("jobs_abandoned_total = %v, want %v", after.jobs, before.jobs+abandonedJobs)
	}
}
