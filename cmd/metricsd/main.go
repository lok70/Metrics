package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	_ "github.com/jackc/pgx/v5/stdlib"

	"metricscollector/internal/monitoring"
	"metricscollector/internal/persist"
	"metricscollector/internal/protocol"
	"metricscollector/internal/server"
	"metricscollector/internal/store"
)

func main() {
	addr := flag.String("addr", ":9000", "TCP listen address")
	metricsAddr := flag.String("metrics-addr", ":9100", "Prometheus HTTP listen address")
	flushInterval := flag.Duration("flush-interval", 5*time.Second, "flush interval")
	flushTimeout := flag.Duration("flush-timeout", 3*time.Second, "flush timeout")
	dsn := flag.String("dsn", "", "PostgreSQL DSN; when empty, persistence is disabled")
	dbDriver := flag.String("db-driver", "pgx", "database/sql driver name")
	table := flag.String("table", "metrics", "table to insert metrics into")
	flag.Parse()

	logger := log.New(os.Stdout, "metricsd ", log.LstdFlags|log.Lmicroseconds)
	metricStore := store.NewMetricStore()
	registry := prometheus.NewRegistry()
	appMetrics := monitoring.New(registry, metricStore)

	persister, closer := buildPersister(*dbDriver, *dsn, *table, logger)
	defer closer()
	persister = monitoring.WrapPersister(persister, appMetrics)

	flusher := persist.NewFlusher(metricStore, persister, *flushInterval, *flushTimeout, logger)
	flusher.Start()

	callbacks := server.Callbacks{
		OnConnect: func(_ net.Addr) {
			appMetrics.IncConnectionOpened()
		},
		OnDisconnect: func(_ net.Addr) {
			appMetrics.IncConnectionClosed()
		},
		OnMetric: func(_ protocol.Metric) {
			appMetrics.IncMetricReceived()
		},
		OnError: func(err error) {
			if strings.Contains(err.Error(), "decode frame") {
				appMetrics.IncDecodeError()
			} else {
				appMetrics.IncServerError()
			}
			logger.Printf("server error: %v", err)
		},
	}

	srv := server.New(*addr, metricStore, callbacks)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	metricsSrv := startMetricsServer(*metricsAddr, registry, logger)

	logger.Printf("starting TCP server on %s", *addr)
	if err := srv.Start(ctx); err != nil {
		logger.Fatalf("server start failed: %v", err)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := flusher.Stop(shutdownCtx); err != nil {
		logger.Printf("flusher shutdown error: %v", err)
	}
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Printf("metrics server shutdown error: %v", err)
	}
}

func buildPersister(
	driverName string,
	dsn string,
	table string,
	logger *log.Logger,
) (persist.Persister, func()) {
	if dsn == "" {
		logger.Printf("DSN not set, using noop persister")
		return persist.NoopPersister{}, func() {}
	}

	db, err := sql.Open(driverName, dsn)
	if err != nil {
		logger.Printf("database open failed: %v; fallback to noop persister", err)
		return persist.NoopPersister{}, func() {}
	}

	if pingErr := db.Ping(); pingErr != nil {
		logger.Printf("database ping failed: %v; fallback to noop persister", pingErr)
		_ = db.Close()
		return persist.NoopPersister{}, func() {}
	}

	pgPersister, err := persist.NewPostgresPersister(db, table)
	if err != nil {
		logger.Printf("persister initialization failed: %v; fallback to noop persister", err)
		_ = db.Close()
		return persist.NoopPersister{}, func() {}
	}

	logger.Printf("persistence enabled: table=%s", table)
	return pgPersister, func() {
		_ = db.Close()
	}
}

func startMetricsServer(addr string, registry *prometheus.Registry, logger *log.Logger) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 3 * time.Second,
	}

	go func() {
		logger.Printf("starting metrics endpoint on %s/metrics", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Printf("metrics endpoint failed: %v", err)
		}
	}()

	return srv
}
