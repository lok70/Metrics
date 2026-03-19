package persist

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"metricscollector/internal/store"
)

type Flusher struct {
	store        *store.MetricStore
	persister    Persister
	interval     time.Duration
	flushTimeout time.Duration
	logger       *log.Logger

	stopCh chan struct{}
	doneCh chan struct{}

	startOnce sync.Once
	stopOnce  sync.Once
}

func NewFlusher(
	store *store.MetricStore,
	persister Persister,
	interval time.Duration,
	flushTimeout time.Duration,
	logger *log.Logger,
) *Flusher {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	if flushTimeout <= 0 {
		flushTimeout = interval
	}
	if persister == nil {
		persister = NoopPersister{}
	}

	return &Flusher{
		store:        store,
		persister:    persister,
		interval:     interval,
		flushTimeout: flushTimeout,
		logger:       logger,
		stopCh:       make(chan struct{}),
		doneCh:       make(chan struct{}),
	}
}

func (f *Flusher) Start() {
	f.startOnce.Do(func() {
		go f.run()
	})
}

func (f *Flusher) Stop(ctx context.Context) error {
	f.stopOnce.Do(func() {
		close(f.stopCh)
	})

	select {
	case <-f.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *Flusher) FlushOnce(ctx context.Context) error {
	if f.store == nil {
		return errors.New("store is not configured")
	}

	batch := f.store.DrainPending()
	if len(batch) == 0 {
		return nil
	}

	if err := f.persister.Persist(ctx, batch); err != nil {
		f.store.RequeueFront(batch)
		return fmt.Errorf("persist batch: %w", err)
	}

	return nil
}

func (f *Flusher) run() {
	defer close(f.doneCh)

	ticker := time.NewTicker(f.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := f.flushWithTimeout(); err != nil && f.logger != nil {
				f.logger.Printf("flush error: %v", err)
			}
		case <-f.stopCh:
			if err := f.flushWithTimeout(); err != nil && f.logger != nil {
				f.logger.Printf("final flush error: %v", err)
			}
			return
		}
	}
}

func (f *Flusher) flushWithTimeout() error {
	ctx, cancel := context.WithTimeout(context.Background(), f.flushTimeout)
	defer cancel()
	return f.FlushOnce(ctx)
}
