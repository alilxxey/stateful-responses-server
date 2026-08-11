// Package jobs runs background work on Postgres alone.
//
// The queue is the jobs table claimed with FOR UPDATE SKIP LOCKED: there is no
// external broker, because the queue is small, it has to survive a restart, and
// a broker would add a second stateful thing to operate for no gain.
//
// Two workers exist beyond the background-response runner itself: a reaper that
// requeues jobs whose pod disappeared while holding the claim, and retention,
// which drops whole expired partitions rather than deleting rows.
package jobs
