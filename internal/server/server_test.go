package server

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"metricscollector/internal/protocol"
	"metricscollector/internal/store"
)

func TestServerReceivesMetric(t *testing.T) {
	t.Parallel()

	metricStore := store.NewMetricStore()
	metricCh := make(chan protocol.Metric, 1)
	errCh := make(chan error, 1)

	srv := New("127.0.0.1:0", metricStore, Callbacks{
		OnMetric: func(metric protocol.Metric) {
			select {
			case metricCh <- metric:
			default:
			}
		},
		OnError: func(err error) {
			select {
			case errCh <- err:
			default:
			}
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- srv.Start(ctx)
	}()

	addr := waitForServerAddr(t, srv, time.Second)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}

	input := protocol.Metric{
		Timestamp: 10,
		Name:      "cpu",
		Value:     7.5,
	}
	payload, err := protocol.Encode(input)
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}
	if _, err := conn.Write(payload); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	_ = conn.Close()

	select {
	case got := <-metricCh:
		if got != input {
			t.Fatalf("metric mismatch: got=%+v want=%+v", got, input)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting OnMetric callback")
	}

	waitForCondition(t, time.Second, func() bool {
		return metricStore.PendingCount() == 1
	})

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("server returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting server shutdown")
	}

	select {
	case err := <-errCh:
		t.Fatalf("unexpected server error callback: %v", err)
	default:
	}
}

func waitForServerAddr(t *testing.T, srv *Server, timeout time.Duration) string {
	t.Helper()
	var addr string
	waitForCondition(t, timeout, func() bool {
		addr = srv.Addr()
		return !strings.HasSuffix(addr, ":0")
	})
	return addr
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition wait timeout")
}
