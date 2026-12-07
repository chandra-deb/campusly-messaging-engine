package metrics

import (
	"database/sql"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestLatencyBoundsAreWellFormed(t *testing.T) {
	if len(latencyBoundNanos) != BucketCount || len(latencyBoundLabels) != BucketCount {
		t.Fatalf("bucket tables disagree: %d nanos, %d labels", len(latencyBoundNanos), len(latencyBoundLabels))
	}
	for i := range latencyBoundNanos {
		if i > 0 && latencyBoundNanos[i] <= latencyBoundNanos[i-1] {
			t.Fatalf("bounds are not ascending at %d", i)
		}
		label, err := strconv.ParseFloat(latencyBoundLabels[i], 64)
		if err != nil {
			t.Fatalf("bound label %q is not a number: %v", latencyBoundLabels[i], err)
		}
		if want := float64(latencyBoundNanos[i]) / 1e9; label != want {
			t.Fatalf("bound %d: label %q != %v seconds", i, latencyBoundLabels[i], want)
		}
	}
	if latencyBoundLabels[BucketCount-1] != "5" {
		t.Fatalf("largest bound = %q, want 5", latencyBoundLabels[BucketCount-1])
	}
}

func TestHistogramObserveIsCumulative(t *testing.T) {
	var hist Histogram
	observations := []time.Duration{
		0, 400 * time.Microsecond, 500 * time.Microsecond, 501 * time.Microsecond,
		2 * time.Millisecond, -5 * time.Millisecond, 6 * time.Second,
	}
	for _, d := range observations {
		hist.Observe(d)
	}
	if got := hist.Count(); got != uint64(len(observations)) {
		t.Fatalf("count = %d, want %d", got, len(observations))
	}
	wantSum := int64(0) + 400_000 + 500_000 + 501_000 + 2_000_000 + 0 + 6_000_000_000
	if got := hist.SumNanos(); got != uint64(wantSum) {
		t.Fatalf("sum = %d, want %d", got, wantSum)
	}

	// Cumulative buckets: <= 0.0005 counts 0, 400us, 500us (negative clamped).
	if got := hist.buckets[0].Load(); got != 4 {
		t.Fatalf("first bucket = %d, want 4", got)
	}
	// <= 0.001 adds 501us.
	if got := hist.buckets[1].Load(); got != 1 {
		t.Fatalf("second bucket = %d, want 1", got)
	}
	// <= 0.002 adds 2ms.
	if got := hist.buckets[2].Load(); got != 1 {
		t.Fatalf("third bucket = %d, want 1", got)
	}
	if got := hist.buckets[3].Load(); got != 0 {
		t.Fatalf("fourth bucket = %d, want 0", got)
	}
	// 6s overflows every finite bucket.
	var finite uint64
	for i := range hist.buckets {
		finite += hist.buckets[i].Load()
	}
	if finite != uint64(len(observations)-1) {
		t.Fatalf("finite bucket total = %d, want %d", finite, len(observations)-1)
	}
}

func TestWriteHistogramWithoutLabel(t *testing.T) {
	var hist Histogram
	hist.Observe(1500 * time.Microsecond)
	var out strings.Builder
	WriteHistogram(&out, "messaging_test_seconds", "Test durations.", "", []HistogramSeries{{Hist: &hist}})
	body := out.String()

	for _, want := range []string{
		"# HELP messaging_test_seconds Test durations.",
		"# TYPE messaging_test_seconds histogram",
		`messaging_test_seconds_bucket{le="0.0005"} 0`,
		`messaging_test_seconds_bucket{le="0.001"} 0`,
		`messaging_test_seconds_bucket{le="0.002"} 1`,
		`messaging_test_seconds_bucket{le="+Inf"} 1`,
		"messaging_test_seconds_sum 0.0015",
		"messaging_test_seconds_count 1",
	} {
		if !strings.Contains(body, want+"\n") {
			t.Fatalf("missing %q in:\n%s", want, body)
		}
	}
	if strings.Contains(body, `messaging_test_seconds_sum{`) || strings.Contains(body, `messaging_test_seconds_count{`) {
		t.Fatalf("unlabelled family emitted labels:\n%s", body)
	}
	// 13 finite bounds plus +Inf.
	if got := strings.Count(body, "messaging_test_seconds_bucket{"); got != BucketCount+1 {
		t.Fatalf("bucket lines = %d, want %d", got, BucketCount+1)
	}
}

func TestWriteHistogramWithLabel(t *testing.T) {
	var hint, idle Histogram
	hint.Observe(time.Millisecond)
	idle.Observe(3 * time.Millisecond)
	idle.Observe(3 * time.Millisecond)
	var out strings.Builder
	WriteHistogram(&out, "messaging_ws_revalidation_duration_seconds", "Revalidation durations.", "kind", []HistogramSeries{
		{Label: "hint", Hist: &hint},
		{Label: "idle", Hist: &idle},
	})
	body := out.String()
	for _, want := range []string{
		`messaging_ws_revalidation_duration_seconds_bucket{kind="hint",le="+Inf"} 1`,
		`messaging_ws_revalidation_duration_seconds_sum{kind="hint"} 0.001`,
		`messaging_ws_revalidation_duration_seconds_count{kind="hint"} 1`,
		`messaging_ws_revalidation_duration_seconds_bucket{kind="idle",le="0.005"} 2`,
		`messaging_ws_revalidation_duration_seconds_count{kind="idle"} 2`,
	} {
		if !strings.Contains(body, want+"\n") {
			t.Fatalf("missing %q in:\n%s", want, body)
		}
	}
}

func TestWriteDBPool(t *testing.T) {
	var out strings.Builder
	WriteDBPool(&out, "api", sql.DBStats{
		MaxOpenConnections: 16,
		OpenConnections:    5,
		InUse:              2,
		Idle:               3,
		WaitCount:          7,
		WaitDuration:       2500 * time.Millisecond,
		MaxIdleClosed:      11,
		MaxIdleTimeClosed:  12,
		MaxLifetimeClosed:  13,
	})
	body := out.String()
	for _, want := range []string{
		"# TYPE messaging_db_pool_max_open_connections gauge",
		`messaging_db_pool_max_open_connections{role="api"} 16`,
		`messaging_db_pool_open_connections{role="api"} 5`,
		`messaging_db_pool_in_use_connections{role="api"} 2`,
		`messaging_db_pool_idle_connections{role="api"} 3`,
		`messaging_db_pool_wait_total{role="api"} 7`,
		`messaging_db_pool_wait_seconds_total{role="api"} 2.5`,
		`messaging_db_pool_max_idle_closed_total{role="api"} 11`,
		`messaging_db_pool_max_idle_time_closed_total{role="api"} 12`,
		`messaging_db_pool_max_lifetime_closed_total{role="api"} 13`,
	} {
		if !strings.Contains(body, want+"\n") {
			t.Fatalf("missing %q in:\n%s", want, body)
		}
	}
}

func TestWriteDBPoolEscapesRole(t *testing.T) {
	var out strings.Builder
	WriteDBPool(&out, `worker"x`, sql.DBStats{})
	if !strings.Contains(out.String(), `{role="worker\"x"}`) {
		t.Fatalf("role not escaped:\n%s", out.String())
	}
}
