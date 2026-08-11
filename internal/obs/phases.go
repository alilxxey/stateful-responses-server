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
