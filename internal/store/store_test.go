package store

import (
	"fmt"
	"sync"
	"testing"

	"metricscollector/internal/protocol"
)

func TestMetricStoreAddSnapshotAndDrain(t *testing.T) {
	t.Parallel()

	s := NewMetricStore()
	s.Add(protocol.Metric{Timestamp: 10, Name: "cpu", Value: 1.5})
	s.Add(protocol.Metric{Timestamp: 20, Name: "cpu", Value: 2.5})
	s.Add(protocol.Metric{Timestamp: 15, Name: "mem", Value: 99.0})

	snapshot := s.SnapshotAggregates()
	cpu := snapshot["cpu"]
	if cpu.Count != 2 {
		t.Fatalf("cpu count mismatch: got=%d want=2", cpu.Count)
	}
	if cpu.Sum != 4.0 {
		t.Fatalf("cpu sum mismatch: got=%f want=4.0", cpu.Sum)
	}
	if cpu.Min != 1.5 || cpu.Max != 2.5 {
		t.Fatalf("cpu min/max mismatch: min=%f max=%f", cpu.Min, cpu.Max)
	}
	if cpu.LastTimestamp != 20 || cpu.LastValue != 2.5 {
		t.Fatalf("cpu last mismatch: ts=%d value=%f", cpu.LastTimestamp, cpu.LastValue)
	}

	if s.PendingCount() != 3 {
		t.Fatalf("pending count mismatch before drain: got=%d want=3", s.PendingCount())
	}

	batch := s.DrainPending()
	if len(batch) != 3 {
		t.Fatalf("drained batch mismatch: got=%d want=3", len(batch))
	}
	if s.PendingCount() != 0 {
		t.Fatalf("pending count mismatch after drain: got=%d want=0", s.PendingCount())
	}
}

func TestMetricStoreConcurrentAdd(t *testing.T) {
	t.Parallel()

	s := NewMetricStore()
	const workers = 8
	const perWorker = 500

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				s.Add(protocol.Metric{
					Timestamp: int64(i),
					Name:      fmt.Sprintf("metric_%d", i%3),
					Value:     float64(worker + i),
				})
			}
		}(w)
	}
	wg.Wait()

	want := workers * perWorker
	if s.PendingCount() != want {
		t.Fatalf("pending count mismatch: got=%d want=%d", s.PendingCount(), want)
	}
}

func TestMetricStoreRequeueFront(t *testing.T) {
	t.Parallel()

	s := NewMetricStore()
	s.Add(protocol.Metric{Timestamp: 1, Name: "a", Value: 1})
	s.Add(protocol.Metric{Timestamp: 2, Name: "b", Value: 2})

	drained := s.DrainPending()
	if len(drained) != 2 {
		t.Fatalf("drained mismatch: got=%d want=2", len(drained))
	}

	s.RequeueFront(drained)
	if s.PendingCount() != 2 {
		t.Fatalf("pending count mismatch after requeue: got=%d want=2", s.PendingCount())
	}
}
