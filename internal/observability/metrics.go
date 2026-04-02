package observability

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	Registry          *prometheus.Registry
	rpcLatency        *prometheus.HistogramVec
	rpcFailures       *prometheus.CounterVec
	indexingLagBlocks prometheus.Gauge
	indexingLagSecs   prometheus.Gauge
}

func NewMetrics() *Metrics {
	registry := prometheus.NewRegistry()
	m := &Metrics{
		Registry: registry,
		rpcLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "chain_index",
			Name:      "rpc_latency_seconds",
			Help:      "Latency of RPC calls.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"method"}),
		rpcFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "chain_index",
			Name:      "rpc_failures_total",
			Help:      "Failed RPC calls.",
		}, []string{"method"}),
		indexingLagBlocks: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "chain_index",
			Name:      "indexing_lag_blocks",
			Help:      "Difference between the latest finalized block and the latest indexed block.",
		}),
		indexingLagSecs: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "chain_index",
			Name:      "indexing_lag_seconds",
			Help:      "Approximate time lag based on the latest indexed block timestamp.",
		}),
	}
	registry.MustRegister(m.rpcLatency, m.rpcFailures, m.indexingLagBlocks, m.indexingLagSecs)
	return m
}

func (m *Metrics) ObserveRPC(method string, duration time.Duration, failed bool) {
	if m == nil {
		return
	}
	m.rpcLatency.WithLabelValues(method).Observe(duration.Seconds())
	if failed {
		m.rpcFailures.WithLabelValues(method).Inc()
	}
}

func (m *Metrics) SetLag(blocks uint64, seconds float64) {
	if m == nil {
		return
	}
	m.indexingLagBlocks.Set(float64(blocks))
	if seconds < 0 {
		seconds = 0
	}
	m.indexingLagSecs.Set(seconds)
}

func (m *Metrics) Handler() http.Handler {
	if m == nil {
		return http.NotFoundHandler()
	}
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}
