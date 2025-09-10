package server

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/rs/zerolog"
)

// HealthServer простой HTTP сервер только с healthcheck
type HealthServer struct {
	httpServer *http.Server
	logger     zerolog.Logger
}

// NewHealthServer создает новый HTTP сервер только с healthcheck endpoint
func NewHealthServer(port string, logger zerolog.Logger) *HealthServer {
	mux := http.NewServeMux()
	
	// Единственный endpoint - healthcheck
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{"status":"ok"}`)
	})

	return &HealthServer{
		httpServer: &http.Server{
			Addr:         ":" + port,
			Handler:      mux,
			ReadTimeout:  10 * time.Second,
			WriteTimeout: 10 * time.Second,
			IdleTimeout:  60 * time.Second,
		},
		logger: logger,
	}
}

// Start запускает HTTP сервер
func (s *HealthServer) Start() error {
	s.logger.Info().
		Str("addr", s.httpServer.Addr).
		Msg("Starting healthcheck HTTP server")

	if err := s.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("failed to start HTTP server: %w", err)
	}
	return nil
}

// Stop останавливает HTTP сервер
func (s *HealthServer) Stop(ctx context.Context) error {
	s.logger.Info().Msg("Stopping healthcheck HTTP server")
	return s.httpServer.Shutdown(ctx)
}
