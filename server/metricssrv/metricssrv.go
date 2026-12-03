package metricssrv

import (
	"context"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/mailgun/kafka-pixy/actor"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// T serves Prometheus metrics on a dedicated internal HTTP listener.
type T struct {
	listener net.Listener
	server   *http.Server
	errorCh  chan error
	wg       sync.WaitGroup
}

func New(addr string, gatherer prometheus.Gatherer) (*T, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, errors.Wrap(err, "failed to create metrics listener")
	}
	mux := http.NewServeMux()
	handler := promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{})
	mux.Handle("/_metrics", handler)
	mux.Handle("/metrics", handler)
	return &T{
		listener: listener,
		server: &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
			WriteTimeout:      10 * time.Second,
			IdleTimeout:       30 * time.Second,
		},
		errorCh: make(chan error, 1),
	}, nil
}

func (s *T) Start() {
	actor.Spawn(actor.Root().NewChild("metrics"), &s.wg, func() {
		if err := s.server.Serve(s.listener); err != nil && err != http.ErrServerClosed {
			s.errorCh <- errors.Wrap(err, "metrics server failed")
		}
	})
}

func (s *T) ErrorCh() <-chan error {
	return s.errorCh
}

func (s *T) Stop() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.server.Shutdown(ctx); err != nil {
		actor.Root().Log().WithError(err).Error("Failed to shut down metrics server gracefully")
		if err := s.server.Close(); err != nil {
			actor.Root().Log().WithError(err).Error("Failed to close metrics server")
		}
	}
	// Shutdown only closes listeners already registered by Serve.
	if err := s.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		actor.Root().Log().WithError(err).Error("Failed to close metrics listener")
	}
	s.wg.Wait()
	close(s.errorCh)
}
