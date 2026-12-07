// Package metrics renders Prometheus text exposition for the messaging roles.
//
// The package is deliberately small: fixed histogram bounds, lock-free
// counters, and a strict label allowlist shared by every caller. Label values
// are supplied as plain strings by call sites; the only accepted label keys in
// the engine are role, route, status, kind and le, so no exposition here can
// carry a conversation ID, message ID, principal, address or path.
package metrics

import (
	"database/sql"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// BucketCount is the number of finite latency buckets. The +Inf bucket is
// implicit and always equals the observation count.
const BucketCount = 13

// Latency bounds are fixed and shared so latency series stay comparable
// between the API, worker, edge and proxy roles.
var (
	latencyBoundNanos = [BucketCount]int64{
		500_000, 1_000_000, 2_000_000, 5_000_000, 10_000_000, 20_000_000,
		50_000_000, 100_000_000, 250_000_000, 500_000_000, 1_000_000_000,
		2_500_000_000, 5_000_000_000,
	}
	latencyBoundLabels = [BucketCount]string{
		"0.0005", "0.001", "0.002", "0.005", "0.01", "0.02", "0.05",
		"0.1", "0.25", "0.5", "1", "2.5", "5",
	}
)

// Histogram is a lock-free cumulative latency histogram. Observations below
// zero are clamped to zero so clock adjustments cannot corrupt the sum.
type Histogram struct {
	buckets  [BucketCount]atomic.Uint64
	count    atomic.Uint64
	sumNanos atomic.Uint64
}

// Observe records one duration. It performs a fixed 13-step bucket scan and
// never allocates.
func (h *Histogram) Observe(d time.Duration) {
	nanos := int64(d)
	if nanos < 0 {
		nanos = 0
	}
	h.count.Add(1)
	h.sumNanos.Add(uint64(nanos))
	for i := range latencyBoundNanos {
		if nanos <= latencyBoundNanos[i] {
			h.buckets[i].Add(1)
			return
		}
	}
}

// Count reports the number of observations.
func (h *Histogram) Count() uint64 { return h.count.Load() }

// SumNanos reports the accumulated observation duration in nanoseconds.
func (h *Histogram) SumNanos() uint64 { return h.sumNanos.Load() }

// HistogramSeries binds one allowlisted label value to a histogram. Label is
// ignored when the family is written without a label key.
type HistogramSeries struct {
	Label string
	Hist  *Histogram
}

// WriteHistogram writes one Prometheus 0.0.4 histogram family. Buckets are
// emitted cumulatively in ascending order followed by +Inf, then _sum in
// seconds and _count. When labelKey is empty the metric carries no labels
// except le; otherwise each series is labelled labelKey="Label".
func WriteHistogram(out io.Writer, name, help, labelKey string, series []HistogramSeries) {
	fmt.Fprintf(out, "# HELP %s %s\n# TYPE %s histogram\n", name, help, name)
	for _, series := range series {
		hist := series.Hist
		var cumulative uint64
		for i := range latencyBoundLabels {
			cumulative += hist.buckets[i].Load()
			fmt.Fprintf(out, "%s_bucket%s %d\n", name, histogramLabels(labelKey, series.Label, latencyBoundLabels[i]), cumulative)
		}
		count := hist.count.Load()
		fmt.Fprintf(out, "%s_bucket%s %d\n", name, histogramLabels(labelKey, series.Label, "+Inf"), count)
		fmt.Fprintf(out, "%s_sum%s %s\n", name, histogramLabels(labelKey, series.Label, ""),
			strconv.FormatFloat(float64(hist.sumNanos.Load())/1e9, 'f', -1, 64))
		fmt.Fprintf(out, "%s_count%s %d\n", name, histogramLabels(labelKey, series.Label, ""), count)
	}
}

func histogramLabels(labelKey, label, le string) string {
	var b strings.Builder
	if labelKey != "" || le != "" {
		b.WriteByte('{')
	}
	if labelKey != "" {
		b.WriteString(labelKey)
		b.WriteString(`="`)
		b.WriteString(escapeLabel(label))
		b.WriteByte('"')
		if le != "" {
			b.WriteByte(',')
		}
	}
	if le != "" {
		b.WriteString(`le="`)
		b.WriteString(le)
		b.WriteByte('"')
	}
	if b.Len() > 0 {
		b.WriteByte('}')
	}
	return b.String()
}

// WriteDBPool writes the database pool gauges and counters shared by the API,
// worker and edge roles. Role must be one of the fixed internal role names.
func WriteDBPool(out io.Writer, role string, stats sql.DBStats) {
	labels := `{role="` + escapeLabel(role) + `"}`
	writeLabelled := func(name, kind, help, value string) {
		fmt.Fprintf(out, "# HELP %s %s\n# TYPE %s %s\n%s%s %s\n", name, help, name, kind, name, labels, value)
	}
	writeLabelled("messaging_db_pool_max_open_connections", "gauge",
		"Maximum open database connections configured for the role.", strconv.Itoa(stats.MaxOpenConnections))
	writeLabelled("messaging_db_pool_open_connections", "gauge",
		"Current established database connections.", strconv.Itoa(stats.OpenConnections))
	writeLabelled("messaging_db_pool_in_use_connections", "gauge",
		"Database connections currently in use.", strconv.Itoa(stats.InUse))
	writeLabelled("messaging_db_pool_idle_connections", "gauge",
		"Idle database connections available for reuse.", strconv.Itoa(stats.Idle))
	writeLabelled("messaging_db_pool_wait_total", "counter",
		"Total waits for a database connection.", strconv.FormatInt(stats.WaitCount, 10))
	writeLabelled("messaging_db_pool_wait_seconds_total", "counter",
		"Total time spent waiting for a database connection in seconds.",
		strconv.FormatFloat(stats.WaitDuration.Seconds(), 'f', -1, 64))
	writeLabelled("messaging_db_pool_max_idle_closed_total", "counter",
		"Connections closed because the idle pool was full.", strconv.FormatInt(stats.MaxIdleClosed, 10))
	writeLabelled("messaging_db_pool_max_idle_time_closed_total", "counter",
		"Connections closed because they idled past the maximum idle time.", strconv.FormatInt(stats.MaxIdleTimeClosed, 10))
	writeLabelled("messaging_db_pool_max_lifetime_closed_total", "counter",
		"Connections closed because they reached the maximum lifetime.", strconv.FormatInt(stats.MaxLifetimeClosed, 10))
}

func escapeLabel(value string) string {
	if !strings.ContainsAny(value, "\\\"\n") {
		return value
	}
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, `"`, `\"`)
	return strings.ReplaceAll(value, "\n", `\n`)
}
