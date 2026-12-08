package metrics_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/kkk/gameserver/framework/metrics"
)

func TestDispatchCounter(t *testing.T) {
	before := testutil.ToFloat64(metrics.DispatchTotal.WithLabelValues("svc-a"))
	metrics.DispatchTotal.WithLabelValues("svc-a").Inc()
	if got := testutil.ToFloat64(metrics.DispatchTotal.WithLabelValues("svc-a")); got != before+1 {
		t.Fatalf("counter want %v, got %v", before+1, got)
	}
}

func TestGateConnectionsGauge(t *testing.T) {
	metrics.GateConnections.WithLabelValues("g1").Inc()
	metrics.GateConnections.WithLabelValues("g1").Inc()
	metrics.GateConnections.WithLabelValues("g1").Dec()
	if got := testutil.ToFloat64(metrics.GateConnections.WithLabelValues("g1")); got != 1 {
		t.Fatalf("gauge want 1, got %v", got)
	}
}

// TestMetricsEndpoint 验证 /metrics HTTP 输出包含已注册指标。
func TestMetricsEndpoint(t *testing.T) {
	// 先给各 Vec 打点，确保 promhttp 输出中带有对应指标名。
	metrics.DispatchTotal.WithLabelValues("endpoint-test").Inc()
	metrics.RPCCallTotal.WithLabelValues("endpoint-test", "call").Inc()
	metrics.GateConnections.WithLabelValues("endpoint-test").Inc()

	srv := httptest.NewServer(metrics.Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatalf("get metrics: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	out := string(body)
	for _, want := range []string{"kkk_dispatch_total", "kkk_rpc_call_total", "kkk_gate_connections"} {
		if !strings.Contains(out, want) {
			t.Fatalf("metrics output missing %q", want)
		}
	}
}
