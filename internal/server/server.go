package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"

	"metricscollector/internal/protocol"
	"metricscollector/internal/store"
)

type Callbacks struct {
	OnConnect    func(addr net.Addr)
	OnDisconnect func(addr net.Addr)
	OnMetric     func(metric protocol.Metric)
	OnError      func(err error)
}

type Server struct {
	addr          string
	store         *store.MetricStore
	callbacks     Callbacks
	readChunkSize int

	mu       sync.RWMutex
	listener net.Listener
}

func New(addr string, metricStore *store.MetricStore, callbacks Callbacks) *Server {
	return &Server{
		addr:          addr,
		store:         metricStore,
		callbacks:     callbacks,
		readChunkSize: 4096,
	}
}

func (s *Server) Addr() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.addr
}

func (s *Server) Start(ctx context.Context) error {
	if s.store == nil {
		return errors.New("metric store is required")
	}

	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.addr, err)
	}
	s.setListener(ln)
	defer s.setListener(nil)

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			if ctx.Err() != nil {
				return nil
			}
			s.emitError(fmt.Errorf("accept connection: %w", err))
			continue
		}
		go s.handleConnection(conn)
	}
}

func (s *Server) Close() error {
	s.mu.RLock()
	ln := s.listener
	s.mu.RUnlock()
	if ln == nil {
		return nil
	}
	return ln.Close()
}

func (s *Server) handleConnection(conn net.Conn) {
	defer conn.Close()

	if s.callbacks.OnConnect != nil {
		s.callbacks.OnConnect(conn.RemoteAddr())
	}
	defer func() {
		if s.callbacks.OnDisconnect != nil {
			s.callbacks.OnDisconnect(conn.RemoteAddr())
		}
	}()

	tmp := make([]byte, s.readChunkSize)
	buffer := make([]byte, 0, s.readChunkSize)

	for {
		n, err := conn.Read(tmp)
		if n > 0 {
			buffer = append(buffer, tmp[:n]...)
			for len(buffer) > 0 {
				metric, consumed, decodeErr := protocol.DecodeOne(buffer)
				if decodeErr != nil {
					if errors.Is(decodeErr, protocol.ErrIncompleteFrame) {
						break
					}
					s.emitError(fmt.Errorf("decode frame from %s: %w", conn.RemoteAddr(), decodeErr))
					return
				}

				s.store.Add(metric)
				if s.callbacks.OnMetric != nil {
					s.callbacks.OnMetric(metric)
				}
				buffer = buffer[consumed:]
			}
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			s.emitError(fmt.Errorf("read from %s: %w", conn.RemoteAddr(), err))
			return
		}
	}
}

func (s *Server) setListener(ln net.Listener) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listener = ln
}

func (s *Server) emitError(err error) {
	if s.callbacks.OnError != nil {
		s.callbacks.OnError(err)
	}
}
