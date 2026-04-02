package observability

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	io_prometheus_client "github.com/prometheus/client_model/go"
)

func TestNewMetricsRegistersCollectors(t *testing.T) {
	metrics := NewMetrics()
	metrics.ObserveRPC("probe", time.Millisecond, true)
	metrics.SetLag(1, 2)
	families := gatherMetricFamilies(t, metrics)

	for _, name := range []string{
		"chain_index_rpc_latency_seconds",
		"chain_index_rpc_failures_total",
		"chain_index_indexing_lag_blocks",
		"chain_index_indexing_lag_seconds",
	} {
		if _, ok := families[name]; !ok {
			t.Fatalf("expected metric family %q to be registered", name)
		}
	}
}

func TestObserveRPCAndSetLag(t *testing.T) {
	metrics := NewMetrics()
	metrics.ObserveRPC("eth_call", time.Second, true)
	metrics.ObserveRPC("eth_call", 500*time.Millisecond, false)
	metrics.SetLag(12, -5)

	families := gatherMetricFamilies(t, metrics)

	latency := metricWithLabels(t, families["chain_index_rpc_latency_seconds"], map[string]string{"method": "eth_call"})
	if got, want := latency.GetHistogram().GetSampleCount(), uint64(2); got != want {
		t.Fatalf("latency count: got %d want %d", got, want)
	}
	if got, want := latency.GetHistogram().GetSampleSum(), 1.5; got != want {
		t.Fatalf("latency sum: got %v want %v", got, want)
	}

	failures := metricWithLabels(t, families["chain_index_rpc_failures_total"], map[string]string{"method": "eth_call"})
	if got, want := failures.GetCounter().GetValue(), 1.0; got != want {
		t.Fatalf("failure count: got %v want %v", got, want)
	}

	blocks := families["chain_index_indexing_lag_blocks"].GetMetric()[0].GetGauge().GetValue()
	if got, want := blocks, 12.0; got != want {
		t.Fatalf("lag blocks: got %v want %v", got, want)
	}
	seconds := families["chain_index_indexing_lag_seconds"].GetMetric()[0].GetGauge().GetValue()
	if got, want := seconds, 0.0; got != want {
		t.Fatalf("lag seconds: got %v want %v", got, want)
	}
}

func TestHandlerExposesMetrics(t *testing.T) {
	metrics := NewMetrics()
	metrics.ObserveRPC("eth_call", time.Second, false)
	metrics.SetLag(3, 4)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "chain_index_rpc_latency_seconds") || !strings.Contains(body, "chain_index_indexing_lag_blocks") {
		t.Fatalf("metrics response missing expected content: %s", body)
	}
}

func gatherMetricFamilies(t *testing.T, metrics *Metrics) map[string]*io_prometheus_client.MetricFamily {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string]*io_prometheus_client.MetricFamily, len(families))
	for _, family := range families {
		out[family.GetName()] = family
	}
	return out
}

func metricWithLabels(t *testing.T, family *io_prometheus_client.MetricFamily, labels map[string]string) *io_prometheus_client.Metric {
	t.Helper()
	for _, metric := range family.GetMetric() {
		if hasLabels(metric, labels) {
			return metric
		}
	}
	t.Fatalf("metric %q with labels %#v not found", family.GetName(), labels)
	return nil
}

func hasLabels(metric *io_prometheus_client.Metric, labels map[string]string) bool {
	if len(metric.GetLabel()) != len(labels) {
		return false
	}
	for _, label := range metric.GetLabel() {
		if got, ok := labels[label.GetName()]; !ok || got != label.GetValue() {
			return false
		}
	}
	return true
}
