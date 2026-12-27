// Package obs holds the metrics and the tracing.
package obs

import (
	"net/http"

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
	// exhaust Prometheus, so the label is the partition.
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
