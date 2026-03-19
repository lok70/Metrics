package main

import (
	"context"
	"flag"
	"log"
	"math/rand"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"metricscollector/internal/protocol"
)

func main() {
	target := flag.String("target", "127.0.0.1:9000", "TCP target address")
	workers := flag.Int("workers", 4, "number of concurrent load workers")
	rate := flag.Int("rate", 2000, "target send rate (metrics/sec, total across all workers)")
	reportInterval := flag.Duration("report-interval", 5*time.Second, "progress log interval")
	reconnectDelay := flag.Duration("reconnect-delay", 1*time.Second, "delay before reconnect on errors")
	dialTimeout := flag.Duration("dial-timeout", 3*time.Second, "TCP dial timeout")
	namesCSV := flag.String("names", "cpu.usage,mem.usage,disk.io,requests.rps", "comma-separated metric names")
	flag.Parse()

	logger := log.New(os.Stdout, "loadgen ", log.LstdFlags|log.Lmicroseconds)
	if *workers <= 0 {
		logger.Fatalf("workers must be > 0")
	}
	if *rate <= 0 {
		logger.Fatalf("rate must be > 0")
	}

	names := parseNames(*namesCSV)
	if len(names) == 0 {
		logger.Fatalf("no metric names provided")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var sentTotal uint64
	workerRates := distributeRate(*rate, *workers)
	logger.Printf(
		"starting load generator target=%s workers=%d total_rate=%d metrics/sec",
		*target,
		*workers,
		*rate,
	)

	var wg sync.WaitGroup
	for i, workerRate := range workerRates {
		if workerRate == 0 {
			continue
		}
		wg.Add(1)
		go func(workerID int, pps int) {
			defer wg.Done()
			runWorker(ctx, logger, workerID, *target, names, pps, *dialTimeout, *reconnectDelay, &sentTotal)
		}(i, workerRate)
	}

	go reportProgress(ctx, logger, &sentTotal, *reportInterval)

	<-ctx.Done()
	logger.Printf("shutdown requested, waiting workers")
	wg.Wait()
	logger.Printf("stopped, sent_total=%d", atomic.LoadUint64(&sentTotal))
}

func runWorker(
	ctx context.Context,
	logger *log.Logger,
	workerID int,
	target string,
	names []string,
	pps int,
	dialTimeout time.Duration,
	reconnectDelay time.Duration,
	sentTotal *uint64,
) {
	interval := time.Second / time.Duration(pps)
	if interval <= 0 {
		interval = time.Nanosecond
	}

	random := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)*7919))
	metricCursor := workerID % len(names)

	for {
		if ctx.Err() != nil {
			return
		}

		conn, err := net.DialTimeout("tcp", target, dialTimeout)
		if err != nil {
			logger.Printf("worker=%d dial failed: %v", workerID, err)
			waitOrDone(ctx, reconnectDelay)
			continue
		}

		ticker := time.NewTicker(interval)
		for {
			select {
			case <-ctx.Done():
				ticker.Stop()
				_ = conn.Close()
				return
			case <-ticker.C:
				metric := protocol.Metric{
					Timestamp: time.Now().UnixNano(),
					Name:      names[metricCursor],
					Value:     random.Float64() * 100,
				}
				metricCursor++
				if metricCursor >= len(names) {
					metricCursor = 0
				}

				frame, encErr := protocol.Encode(metric)
				if encErr != nil {
					logger.Printf("worker=%d encode failed: %v", workerID, encErr)
					continue
				}

				if writeErr := writeFull(conn, frame); writeErr != nil {
					logger.Printf("worker=%d write failed: %v", workerID, writeErr)
					ticker.Stop()
					_ = conn.Close()
					waitOrDone(ctx, reconnectDelay)
					goto reconnect
				}
				atomic.AddUint64(sentTotal, 1)
			}
		}
	reconnect:
	}
}

func writeFull(conn net.Conn, data []byte) error {
	for len(data) > 0 {
		n, err := conn.Write(data)
		if err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func reportProgress(ctx context.Context, logger *log.Logger, sentTotal *uint64, every time.Duration) {
	if every <= 0 {
		every = 5 * time.Second
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()

	prev := atomic.LoadUint64(sentTotal)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			curr := atomic.LoadUint64(sentTotal)
			diff := curr - prev
			prev = curr
			perSec := float64(diff) / every.Seconds()
			logger.Printf("sent_total=%d recent_rate=%.1f metrics/sec", curr, perSec)
		}
	}
}

func distributeRate(total int, workers int) []int {
	out := make([]int, workers)
	base := total / workers
	rest := total % workers
	for i := 0; i < workers; i++ {
		out[i] = base
		if i < rest {
			out[i]++
		}
	}
	return out
}

func parseNames(csv string) []string {
	parts := strings.Split(csv, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		name := strings.TrimSpace(part)
		if name == "" {
			continue
		}
		if len(name) > 255 {
			out = append(out, name[:255])
			continue
		}
		out = append(out, name)
	}
	return out
}

func waitOrDone(ctx context.Context, d time.Duration) {
	if d <= 0 {
		d = time.Second
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
