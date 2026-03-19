package store

import (
	"sync"

	"metricscollector/internal/protocol"
)

// Aggregate keeps in-memory rollup per metric name.
type Aggregate struct {
	Count         int64
	Sum           float64
	Min           float64
	Max           float64
	LastTimestamp int64
	LastValue     float64
}

// MetricStore is a thread-safe store for pending points and aggregates.
type MetricStore struct {
	mu         sync.RWMutex
	aggregates map[string]Aggregate
	pending    []protocol.Metric
}

func NewMetricStore() *MetricStore {
	return &MetricStore{
		aggregates: make(map[string]Aggregate),
		pending:    make([]protocol.Metric, 0, 1024),
	}
}

func (s *MetricStore) Add(metric protocol.Metric) {
	s.mu.Lock()
	defer s.mu.Unlock()

	agg, ok := s.aggregates[metric.Name]
	if !ok {
		agg = Aggregate{
			Min:           metric.Value,
			Max:           metric.Value,
			LastTimestamp: metric.Timestamp,
			LastValue:     metric.Value,
		}
	}

	agg.Count++
	agg.Sum += metric.Value
	if metric.Value < agg.Min {
		agg.Min = metric.Value
	}
	if metric.Value > agg.Max {
		agg.Max = metric.Value
	}
	if metric.Timestamp >= agg.LastTimestamp {
		agg.LastTimestamp = metric.Timestamp
		agg.LastValue = metric.Value
	}

	s.aggregates[metric.Name] = agg
	s.pending = append(s.pending, metric)
}

func (s *MetricStore) SnapshotAggregates() map[string]Aggregate {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make(map[string]Aggregate, len(s.aggregates))
	for name, agg := range s.aggregates {
		out[name] = agg
	}
	return out
}

// DrainPending acquires exclusive lock, takes all pending metrics and clears the buffer.
func (s *MetricStore) DrainPending() []protocol.Metric {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.pending) == 0 {
		return nil
	}

	batch := make([]protocol.Metric, len(s.pending))
	copy(batch, s.pending)
	s.pending = s.pending[:0]
	return batch
}

// RequeueFront puts a failed batch back to the head of queue.
func (s *MetricStore) RequeueFront(metrics []protocol.Metric) {
	if len(metrics) == 0 {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	combined := make([]protocol.Metric, 0, len(metrics)+len(s.pending))
	combined = append(combined, metrics...)
	combined = append(combined, s.pending...)
	s.pending = combined
}

func (s *MetricStore) PendingCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.pending)
}
