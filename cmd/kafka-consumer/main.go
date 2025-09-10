package main

import (
	"context"
	"fmt"
	"go-kafka-proxy/internal/config"
	"go-kafka-proxy/internal/kafka"
	"go-kafka-proxy/internal/server"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

func main() {
	// Настройка zerolog
	zerolog.TimeFieldFormat = time.RFC3339
	logger := zerolog.New(zerolog.ConsoleWriter{
		Out:        os.Stdout,
		TimeFormat: "15:04:05",
		FormatLevel: func(i interface{}) string {
			return fmt.Sprintf("| %-6s|", i)
		},
		FormatMessage: func(i interface{}) string {
			return fmt.Sprintf("%-50s", i)
		},
	}).With().Timestamp().Logger()

	// Устанавливаем глобальный logger
	log.Logger = logger

	logger.Info().Msg("🚀 Starting Kafka Consumer")

	// Загружаем конфигурацию
	cfg, err := config.Load()
	if err != nil {
		logger.Fatal().Err(err).Msg("Failed to load config")
	}

	// Проверяем обязательные параметры
	if err := validateConfig(cfg); err != nil {
		logger.Fatal().Err(err).Msg("Invalid configuration")
	}

	// Логируем конфигурацию
	logConfig(cfg, logger)

	// Создаем Kafka consumer
	consumer, err := kafka.NewConsumer(
		cfg.KafkaBrokers,
		cfg.KafkaTopic,
		cfg.KafkaGroupID,
		cfg.ServiceURL,
		cfg,
		logger.With().Str("component", "kafka-consumer").Logger(),
	)
	if err != nil {
		logger.Fatal().Err(err).Msg("Failed to create Kafka consumer")
	}

	// Создаем простой HTTP сервер с healthcheck
	healthServer := server.NewHealthServer(
		cfg.Port,
		logger.With().Str("component", "http-server").Logger(),
	)

	// Канал для graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup

	// Запускаем Kafka consumer
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := consumer.Start(); err != nil {
			logger.Error().Err(err).Msg("Kafka consumer failed")
			cancel()
		}
	}()

	// Запускаем HTTP сервер
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := healthServer.Start(); err != nil {
			logger.Error().Err(err).Msg("HTTP server failed")
			cancel()
		}
	}()

	// Ждем сигналы завершения
	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGINT, syscall.SIGTERM)

	logger.Info().Msg("✅ Kafka Consumer started successfully")
	logger.Info().Msg("🩺 Healthcheck available at http://localhost:" + cfg.Port + "/health")
	logger.Info().Msg("💡 To retry unprocessed messages: export KAFKA_FORCE_RETRY=retry-$(date +%s)")
	logger.Info().Msg("🛑 Press Ctrl+C to stop...")

	select {
	case <-sigterm:
		logger.Info().Msg("🛑 Received shutdown signal")
	case <-ctx.Done():
		logger.Info().Msg("🛑 Context cancelled")
	}

	logger.Info().Msg("🔄 Shutting down gracefully...")

	// Создаем контекст с таймаутом для shutdown
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	// Останавливаем HTTP сервер
	if err := healthServer.Stop(shutdownCtx); err != nil {
		logger.Error().Err(err).Msg("Error stopping HTTP server")
	}

	// Останавливаем Kafka consumer
	if err := consumer.Stop(); err != nil {
		logger.Error().Err(err).Msg("Error stopping Kafka consumer")
	}

	// Ждем завершения всех горутин
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		logger.Info().Msg("✅ All services stopped successfully")
	case <-shutdownCtx.Done():
		logger.Warn().Msg("⚠️  Shutdown timeout exceeded")
	}
}

func validateConfig(cfg *config.Config) error {
	if cfg.KafkaBrokers == "" {
		return fmt.Errorf("KAFKA_BROKERS is required")
	}
	if cfg.KafkaTopic == "" {
		return fmt.Errorf("KAFKA_TOPIC is required")
	}
	if cfg.KafkaGroupID == "" {
		return fmt.Errorf("KAFKA_GROUP_ID is required")
	}
	if cfg.ServiceURL == "" {
		return fmt.Errorf("SERVICE_LOADER_URL is required")
	}
	if cfg.Port == "" {
		cfg.Port = "8081" // Значение по умолчанию для healthcheck
	}
	return nil
}

func logConfig(cfg *config.Config, logger zerolog.Logger) {
	logger.Info().
		Str("brokers", cfg.KafkaBrokers).
		Str("topic", cfg.KafkaTopic).
		Str("group_id", cfg.KafkaGroupID).
		Str("service_url", cfg.ServiceURL).
		Str("port", cfg.Port).
		Str("ssl", cfg.KafkaSSL).
		Msg("Configuration loaded")
}
