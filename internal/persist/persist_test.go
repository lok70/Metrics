package persist

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"metricscollector/internal/protocol"
	"metricscollector/internal/store"
)

type sqlExecMock struct {
	mu      sync.Mutex
	query   string
	args    []any
	execErr error
}

func (m *sqlExecMock) ExecContext(_ context.Context, query string, args ...any) (sql.Result, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.query = query
	m.args = append([]any{}, args...)
	return nil, m.execErr
}

func TestPostgresPersisterBuildsBatchInsert(t *testing.T) {
	t.Parallel()

	exec := &sqlExecMock{}
	p, err := NewPostgresPersister(exec, "metrics")
	if err != nil {
		t.Fatalf("new persister failed: %v", err)
	}

	batch := []protocol.Metric{
		{Timestamp: 1, Name: "cpu", Value: 1.25},
		{Timestamp: 2, Name: "mem", Value: 2.5},
	}
	if err := p.Persist(context.Background(), batch); err != nil {
		t.Fatalf("persist failed: %v", err)
	}

	if !strings.Contains(exec.query, "($1,$2,$3),($4,$5,$6)") {
		t.Fatalf("unexpected query: %s", exec.query)
	}
	if len(exec.args) != 6 {
		t.Fatalf("unexpected args length: got=%d want=6", len(exec.args))
	}
}

func TestPostgresPersisterRejectsUnsafeTable(t *testing.T) {
	t.Parallel()

	_, err := NewPostgresPersister(&sqlExecMock{}, "metrics;drop table")
	if err == nil {
		t.Fatal("expected unsafe table error")
	}
}

type fakePersister struct {
	mu       sync.Mutex
	fail     bool
	calls    int
	batches  [][]protocol.Metric
	notifyCh chan struct{}
}

func (f *fakePersister) Persist(_ context.Context, batch []protocol.Metric) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	copied := make([]protocol.Metric, len(batch))
	copy(copied, batch)
	f.batches = append(f.batches, copied)
	if f.notifyCh != nil {
		select {
		case f.notifyCh <- struct{}{}:
		default:
		}
	}
	if f.fail {
		return errors.New("forced failure")
	}
	return nil
}

func TestFlusherReturnsBatchOnError(t *testing.T) {
	t.Parallel()

	s := store.NewMetricStore()
	s.Add(protocol.Metric{Timestamp: 1, Name: "cpu", Value: 10})

	fp := &fakePersister{fail: true}
	flusher := NewFlusher(s, fp, 50*time.Millisecond, 100*time.Millisecond, nil)

	err := flusher.FlushOnce(context.Background())
	if err == nil {
		t.Fatal("expected flush error")
	}
	if s.PendingCount() != 1 {
		t.Fatalf("batch should be requeued on error, got pending=%d", s.PendingCount())
	}

	fp.fail = false
	if err := flusher.FlushOnce(context.Background()); err != nil {
		t.Fatalf("second flush failed: %v", err)
	}
	if s.PendingCount() != 0 {
		t.Fatalf("pending should be empty after successful flush, got=%d", s.PendingCount())
	}
}

func TestFlusherPeriodic(t *testing.T) {
	t.Parallel()

	s := store.NewMetricStore()
	fp := &fakePersister{notifyCh: make(chan struct{}, 1)}
	flusher := NewFlusher(s, fp, 20*time.Millisecond, 100*time.Millisecond, nil)
	flusher.Start()
	defer func() {
		_ = flusher.Stop(context.Background())
	}()

	s.Add(protocol.Metric{Timestamp: 1, Name: "cpu", Value: 5})

	select {
	case <-fp.notifyCh:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for periodic flush")
	}

	if s.PendingCount() != 0 {
		t.Fatalf("pending should be empty after periodic flush, got=%d", s.PendingCount())
	}
}
