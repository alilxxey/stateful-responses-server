package obs

import "time"

// ObserveDBQuery records the latency of one logical Postgres operation, keyed by
// operation name rather than by SQL text, so a dashboard panel survives a query
// rewrite that leaves the operation's meaning unchanged.
func ObserveDBQuery(operation string, d time.Duration) {
	DBQuerySeconds.WithLabelValues(operation).Observe(d.Seconds())
}

// ObservePoolStats publishes the pgxpool gauges. Acquired and idle are reported
// as separate series rather than folded into one number, so a connection leak
// (total climbing while idle stays flat) is visible without arithmetic in a
// dashboard query.
func ObservePoolStats(acquired, idle, total, maxConns int32) {
	DBPoolConnections.WithLabelValues("acquired").Set(float64(acquired))
	DBPoolConnections.WithLabelValues("idle").Set(float64(idle))
	DBPoolConnections.WithLabelValues("total").Set(float64(total))
	DBPoolMaxConnections.Set(float64(maxConns))
}

// CountItemWritten records one item persisted, by item type. Alongside
// UnknownItemTypeTotal this is the early warning that upstream traffic has
// drifted onto a type the prompt renderer does not yet model.
func CountItemWritten(itemType string) {
	ItemsWrittenTotal.WithLabelValues(itemType).Inc()
}

// ObserveBlob records the stored size of a prefix blob, by kind, and its
// compression ratio against the uncompressed length it was rendered from. A
// zero rawLen (a caller that never set it) is skipped rather than observed as
// a divide-by-zero, since that would otherwise show up as a silent +Inf in
// the ratio histogram instead of the missing input it actually is.
func ObserveBlob(kind string, rawLen, compressedLen int) {
	BlobBytes.WithLabelValues(kind).Observe(float64(compressedLen))
	if rawLen > 0 {
		BlobCompressionRatio.Observe(float64(compressedLen) / float64(rawLen))
	}
}
