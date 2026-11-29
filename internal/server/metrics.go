package server

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics are the Prometheus collectors for the service.
//
// The tenant label is only filled for tenants named in the config file. Any
// other tenant is counted under "other", so a client inventing tenant names
// cannot blow up the series count.
type Metrics struct {
	Requests      *prometheus.CounterVec
	TenantResults *prometheus.CounterVec
	Duration      *prometheus.HistogramVec
	ActiveStreams prometheus.Gauge
	StreamLeases  prometheus.Gauge
	StreamCleanup prometheus.Counter
}

// NewMetrics registers the collectors on reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tenantquota_requests_total",
			Help: "Calls handled, by method and outcome.",
		}, []string{"method", "result"}),
		TenantResults: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tenantquota_tenant_decisions_total",
			Help: "Acquire decisions per configured tenant.",
		}, []string{"tenant", "result"}),
		Duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "tenantquota_request_duration_seconds",
			Help:    "Time to decide a call, including the Redis round trip.",
			Buckets: []float64{.0002, .0005, .001, .002, .005, .01, .025, .05, .1, .25, 1},
		}, []string{"method"}),
		ActiveStreams: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "tenantquota_active_streams",
			Help: "Open Session streams.",
		}),
		StreamLeases: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "tenantquota_stream_leases",
			Help: "Leases currently held by open Session streams.",
		}),
		StreamCleanup: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "tenantquota_stream_leases_released_on_close_total",
			Help: "Leases released because their stream closed.",
		}),
	}
	reg.MustRegister(m.Requests, m.TenantResults, m.Duration, m.ActiveStreams, m.StreamLeases, m.StreamCleanup)
	return m
}
