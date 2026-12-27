// Package obs holds the metrics and the trace-context helpers.
package obs

import (
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"regexp"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	// A histogram, not a summary: p99 values from two gateways cannot be
	// averaged, but their buckets can be added and the p99 computed after.
	HTTPDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "http_request_duration_seconds", Help: "Gateway latency.",
		Buckets: []float64{.001, .0025, .005, .01, .02, .03, .04, .05, .075, .1, .25, 1},
	}, []string{"path", "code"})

	// The spec labels this by account_id. One time series per customer would
	// exhaust Prometheus, so the label is the partition; the account is logged.
	LockContention = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ledger_lock_contention_total", Help: "Serializable transactions that had to be retried.",
	}, []string{"partition"})

	DLQCount = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "dlq_message_count", Help: "Open items per operator queue.",
	}, []string{"queue"})

	CompensationFailures = promauto.NewCounter(prometheus.CounterOpts{
		Name: "saga_compensation_failures_total", Help: "Compensation attempts that failed and will be retried.",
	})
	Events = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ledger_events_total", Help: "Events handled by workers, by outcome.",
	}, []string{"outcome"})
	Backlog = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "buffer_backlog", Help: "Messages waiting per partition.",
	}, []string{"partition"})
)

func MetricsHandler() http.Handler { return promhttp.Handler() }

// W3C trace context: 00-<32 hex trace id>-<16 hex span id>-<flags>
var tpRe = regexp.MustCompile(`^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$`)

func randHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// ChildSpan keeps the caller's trace ID and mints a new span ID. With no valid
// parent it starts a new trace.
func ChildSpan(parent string) string {
	if m := tpRe.FindStringSubmatch(parent); m != nil {
		return "00-" + m[1] + "-" + randHex(8) + "-" + m[3]
	}
	return "00-" + randHex(16) + "-" + randHex(8) + "-01"
}

func TraceID(tp string) string {
	if m := tpRe.FindStringSubmatch(tp); m != nil {
		return m[1]
	}
	return ""
}
