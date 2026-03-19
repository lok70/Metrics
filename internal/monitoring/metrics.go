package monitoring

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"metricscollector/internal/store"
)

type AppMetrics struct {
	connectionsOpened prometheus.Counter
	connectionsClosed prometheus.Counter
	activeConnections prometheus.Gauge

	metricsReceived prometheus.Counter
	decodeErrors    prometheus.Counter
	serverErrors    prometheus.Counter

	flushTotal          prometheus.Counter
	flushErrors         prometheus.Counter
	flushBatchSize      prometheus.Histogram
	flushDurationSecond prometheus.Histogram
}

func New(registry *prometheus.Registry, metricStore *store.MetricStore) *AppMetrics {
	m := &AppMetrics{
		connectionsOpened: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "metricsd_connections_opened_total",
			Help: "Total number of accepted TCP connections.",
		}),
		connectionsClosed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "metricsd_connections_closed_total",
			Help: "Total number of closed TCP connections.",
		}),
		activeConnections: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "metricsd_active_connections",
			Help: "Current number of open TCP connections.",
		}),
		metricsReceived: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "metricsd_metrics_received_total",
			Help: "Total number of parsed metrics frames.",
		}),
		decodeErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "metricsd_decode_errors_total",
			Help: "Total number of protocol decode errors.",
		}),
		serverErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "metricsd_server_errors_total",
			Help: "Total number of non-decode server errors.",
		}),
		flushTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "metricsd_flush_total",
			Help: "Total number of non-empty flush attempts.",
		}),
		flushErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "metricsd_flush_errors_total",
			Help: "Total number of failed flush attempts.",
		}),
		flushBatchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "metricsd_flush_batch_size",
			Help:    "Batch size distribution for flush operations.",
			Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 2000},
		}),
		flushDurationSecond: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "metricsd_flush_duration_seconds",
			Help:    "Flush duration in seconds.",
			Buckets: prometheus.DefBuckets,
		}),
	}

	registry.MustRegister(
		m.connectionsOpened,
		m.connectionsClosed,
		m.activeConnections,
		m.metricsReceived,
		m.decodeErrors,
		m.serverErrors,
		m.flushTotal,
		m.flushErrors,
		m.flushBatchSize,
		m.flushDurationSecond,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	if metricStore != nil {
		registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "metricsd_pending_metrics",
			Help: "Current number of pending metrics waiting for DB flush.",
		}, func() float64 {
			return float64(metricStore.PendingCount())
		}))
	}

	return m
}

func (m *AppMetrics) IncConnectionOpened() {
	m.connectionsOpened.Inc()
	m.activeConnections.Inc()
}

func (m *AppMetrics) IncConnectionClosed() {
	m.connectionsClosed.Inc()
	m.activeConnections.Dec()
}

func (m *AppMetrics) IncMetricReceived() {
	m.metricsReceived.Inc()
}

func (m *AppMetrics) IncDecodeError() {
	m.decodeErrors.Inc()
}

func (m *AppMetrics) IncServerError() {
	m.serverErrors.Inc()
}

func (m *AppMetrics) ObserveFlush(batchSize int, err error, durationSeconds float64) {
	m.flushTotal.Inc()
	m.flushBatchSize.Observe(float64(batchSize))
	m.flushDurationSecond.Observe(durationSeconds)
	if err != nil {
		m.flushErrors.Inc()
	}
}
