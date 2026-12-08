// Package metrics 提供 prometheus 指标（spec §4.2）。
//
// 指标在包 init 时注册到默认 Registry；各框架层（service/rpc/gate）埋点上报，
// app 通过 /metrics 端点暴露。
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	// DispatchTotal 各服务已处理的消息数。
	DispatchTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "kkk_dispatch_total",
		Help: "total messages dispatched by service",
	}, []string{"service"})

	// HandlerDuration handler 处理耗时（秒）。
	HandlerDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "kkk_handler_duration_seconds",
		Help:    "handler execution duration in seconds",
		Buckets: prometheus.DefBuckets,
	}, []string{"service"})

	// RPCCallTotal 服务间调用数（按目标与类型）。
	RPCCallTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "kkk_rpc_call_total",
		Help: "rpc calls by destination and kind",
	}, []string{"dst", "kind"})

	// RPCLatency 服务间调用耗时（秒）。
	RPCLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "kkk_rpc_call_duration_seconds",
		Help:    "rpc call duration in seconds",
		Buckets: prometheus.DefBuckets,
	}, []string{"dst", "kind"})

	// GateConnections 当前 gate 连接数。
	GateConnections = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kkk_gate_connections",
		Help: "current gate connections",
	}, []string{"gate"})

	// GateBytes gate 收发字节数。
	GateBytes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "kkk_gate_bytes_total",
		Help: "bytes transferred by gate",
	}, []string{"gate", "dir"})
)

func init() {
	prometheus.MustRegister(
		DispatchTotal,
		HandlerDuration,
		RPCCallTotal,
		RPCLatency,
		GateConnections,
		GateBytes,
	)
}

// Handler 返回 /metrics HTTP handler（promhttp 格式）。
func Handler() http.Handler { return promhttp.Handler() }
