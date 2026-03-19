package monitoring

import (
	"context"
	"time"

	"metricscollector/internal/persist"
	"metricscollector/internal/protocol"
)

type instrumentedPersister struct {
	next    persist.Persister
	metrics *AppMetrics
}

func WrapPersister(next persist.Persister, metrics *AppMetrics) persist.Persister {
	if next == nil || metrics == nil {
		return next
	}
	return &instrumentedPersister{
		next:    next,
		metrics: metrics,
	}
}

func (p *instrumentedPersister) Persist(ctx context.Context, batch []protocol.Metric) error {
	start := time.Now()
	err := p.next.Persist(ctx, batch)
	p.metrics.ObserveFlush(len(batch), err, time.Since(start).Seconds())
	return err
}
