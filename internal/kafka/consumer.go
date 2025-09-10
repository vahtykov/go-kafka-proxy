package kafka

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"go-kafka-proxy/internal/config"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/rs/zerolog"
)

// RetryConfig конфигурация для retry логики
type RetryConfig struct {
	MaxRetries        int
	InitialDelay      time.Duration
	MaxDelay          time.Duration
	BackoffMultiplier float64
}

// Consumer - основной Kafka consumer с возможностью принудительного retry
type Consumer struct {
	consumerGroup    sarama.ConsumerGroup
	topic           string
	groupID         string
	serviceURL      string
	httpClient      *http.Client
	ready           chan bool
	retryConfig     RetryConfig
	logger          zerolog.Logger
	
	// Для управления consumer'ом
	ctx              context.Context
	cancel           context.CancelFunc
	wg               sync.WaitGroup
	
	// Для принудительного rebalance
	forceRebalance   chan struct{}
	rebalanceTimeout time.Duration
	lastEnvValue     string // Последнее значение ENV переменной
	
	// Статистика
	stats struct {
		mu                sync.RWMutex
		processedCount    int64
		errorCount        int64
		lastError         string
		lastErrorTime     time.Time
	}
}

// Stats статистика работы consumer'а
type Stats struct {
	ProcessedCount int64     `json:"processed_count"`
	ErrorCount     int64     `json:"error_count"`
	LastError      string    `json:"last_error,omitempty"`
	LastErrorTime  time.Time `json:"last_error_time,omitempty"`
	Status         string    `json:"status"`
	Topic          string    `json:"topic"`
	GroupID        string    `json:"group_id"`
}

// NewConsumer создает новый Kafka consumer с возможностью принудительного retry
func NewConsumer(brokers string, topic string, groupID string, serviceURL string, cfg *config.Config, logger zerolog.Logger) (*Consumer, error) {
	config := sarama.NewConfig()

	// SSL конфигурация
	if cfg.KafkaSSL == "Y" {
		if err := configureSSL(config, cfg.KafkaCertDir); err != nil {
			return nil, fmt.Errorf("failed to configure SSL: %w", err)
		}
		logger.Info().Msg("SSL configuration enabled for Kafka connection")
	}

	// Настройки группы
	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Consumer.Offsets.AutoCommit.Enable = false

	// Настройки производительности
	config.Consumer.MaxProcessingTime = 30 * time.Second
	config.Consumer.Group.Session.Timeout = 30 * time.Second
	config.Consumer.MaxWaitTime = 5 * time.Second
	config.Consumer.Fetch.Max = 10
	config.Consumer.Return.Errors = true

	group, err := sarama.NewConsumerGroup(strings.Split(brokers, ","), groupID, config)
	if err != nil {
		return nil, fmt.Errorf("failed to create consumer group: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &Consumer{
		consumerGroup: group,
		topic:         topic,
		groupID:       groupID,
		serviceURL:    serviceURL,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
		ready:  make(chan bool),
		logger: logger,
		retryConfig: RetryConfig{
			MaxRetries:        3,
			InitialDelay:      1 * time.Second,
			MaxDelay:          30 * time.Second,
			BackoffMultiplier: 2.0,
		},
		ctx:              ctx,
		cancel:           cancel,
		forceRebalance:   make(chan struct{}, 1),
		rebalanceTimeout: 10 * time.Second,
		lastEnvValue:     os.Getenv("KAFKA_FORCE_RETRY"), // Инициализируем текущим значением
	}, nil
}

// configureSSL настраивает SSL для подключения к Kafka
func configureSSL(config *sarama.Config, certDir string) error {
	tlsConfig := &tls.Config{
		InsecureSkipVerify: false,
		MinVersion:         tls.VersionTLS12,
		MaxVersion:         tls.VersionTLS13,
		VerifyPeerCertificate: func(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error {
			return nil
		},
	}

	// Читаем сертификат
	certPEM, err := os.ReadFile(filepath.Join(certDir, "tls_pem.txt"))
	if err != nil {
		return fmt.Errorf("error reading certificate: %w", err)
	}

	// Читаем ключ
	keyPEM, err := os.ReadFile(filepath.Join(certDir, "tls.key"))
	if err != nil {
		return fmt.Errorf("error reading private key: %w", err)
	}

	// Читаем корневой сертификат
	caCertPEM, err := os.ReadFile(filepath.Join(certDir, "tls_root_pem.txt"))
	if err != nil {
		return fmt.Errorf("error reading CA certificate: %w", err)
	}

	// Добавляем корневой сертификат
	caCertPool := x509.NewCertPool()
	if !caCertPool.AppendCertsFromPEM(caCertPEM) {
		return fmt.Errorf("failed to parse CA certificate")
	}
	tlsConfig.RootCAs = caCertPool

	// Загружаем сертификат и ключ клиента
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return fmt.Errorf("error loading certificate and key: %w", err)
	}
	tlsConfig.Certificates = []tls.Certificate{cert}

	// Добавляем ServerName если он есть в сертификате
	if len(cert.Certificate) > 0 {
		if pc, err := x509.ParseCertificate(cert.Certificate[0]); err == nil {
			if len(pc.DNSNames) > 0 {
				tlsConfig.ServerName = pc.DNSNames[0]
			}
		}
	}

	config.Net.TLS.Enable = true
	config.Net.TLS.Config = tlsConfig

	return nil
}

// triggerRebalance принудительно вызывает rebalance для повторного чтения непрочитанных сообщений
func (c *Consumer) triggerRebalance() error {
	select {
	case c.forceRebalance <- struct{}{}:
		c.logger.Info().Msg("Rebalance triggered from ENV - will retry unprocessed messages")
		return nil
	default:
		return fmt.Errorf("rebalance already in progress")
	}
}

// checkEnvTrigger проверяет изменение ENV переменной KAFKA_FORCE_RETRY
func (c *Consumer) checkEnvTrigger() {
	currentValue := os.Getenv("KAFKA_FORCE_RETRY")
	
	// Если значение изменилось и не пустое
	if currentValue != c.lastEnvValue && currentValue != "" {
		c.logger.Info().
			Str("old_value", c.lastEnvValue).
			Str("new_value", currentValue).
			Msg("ENV trigger detected - forcing rebalance")
		
		// Обновляем сохраненное значение
		c.lastEnvValue = currentValue
		
		// Пытаемся вызвать rebalance
		if err := c.triggerRebalance(); err != nil {
			c.logger.Warn().Err(err).Msg("Failed to trigger rebalance from ENV")
		}
	}
}

// startEnvMonitor запускает мониторинг ENV переменной
func (c *Consumer) startEnvMonitor() {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		
		ticker := time.NewTicker(1 * time.Minute) // Проверяем каждую минуту
		defer ticker.Stop()
		
		c.logger.Info().Msg("Started ENV monitor for KAFKA_FORCE_RETRY (checking every minute)")
		
		for {
			select {
			case <-ticker.C:
				c.checkEnvTrigger()
			case <-c.ctx.Done():
				c.logger.Info().Msg("ENV monitor stopped")
				return
			}
		}
	}()
}

// GetStats возвращает статистику работы consumer'а
func (c *Consumer) GetStats() Stats {
	c.stats.mu.RLock()
	defer c.stats.mu.RUnlock()
	
	status := "running"
	select {
	case <-c.ctx.Done():
		status = "stopped"
	default:
		select {
		case <-c.ready:
			status = "ready"
		default:
			status = "starting"
		}
	}

	return Stats{
		ProcessedCount: c.stats.processedCount,
		ErrorCount:     c.stats.errorCount,
		LastError:      c.stats.lastError,
		LastErrorTime:  c.stats.lastErrorTime,
		Status:         status,
		Topic:          c.topic,
		GroupID:        c.groupID,
	}
}

// sendToAPI отправляет сообщение в REST API с retry логикой
func (c *Consumer) sendToAPI(ctx context.Context, messageData []byte) error {
	// Декодируем JSON для получения полей suitCode и eventType
	var message map[string]interface{}
	if err := json.Unmarshal(messageData, &message); err != nil {
		return fmt.Errorf("ошибка декодирования JSON: %w", err)
	}

	// Получаем и приводим к нижнему регистру необходимые поля
	suitCode := strings.ToLower(fmt.Sprint(message["suitCode"]))
	eventType := strings.ToLower(fmt.Sprint(message["eventType"]))

	var (
		method string
		path   string
	)

	// Определяем маршрут
	switch {
	case suitCode == "release" && eventType == "create":
		method = http.MethodPut
		path = "/release/save"
	case suitCode == "release" && eventType == "update":
		method = http.MethodPatch
		path = "/release/update"
	case suitCode == "plan" && eventType == "create":
		method = http.MethodPut
		path = "/plan/save"
	case suitCode == "plan" && eventType == "update":
		method = http.MethodPatch
		path = "/plan/update"
	default:
		return fmt.Errorf("неподдерживаемая комбинация suitCode=%s и eventType=%s", suitCode, eventType)
	}

	url := fmt.Sprintf("%s%s", c.serviceURL, path)

	// Отправляем с retry логикой
	return c.sendWithRetry(ctx, method, url, messageData, suitCode, eventType)
}

// sendWithRetry отправляет HTTP запрос с retry логикой
func (c *Consumer) sendWithRetry(ctx context.Context, method, url string, data []byte, suitCode, eventType string) error {
	var lastErr error
	delay := c.retryConfig.InitialDelay

	logger := c.logger.With().
		Str("method", method).
		Str("url", url).
		Str("suit_code", suitCode).
		Str("event_type", eventType).
		Logger()

	for attempt := 0; attempt <= c.retryConfig.MaxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
				delay = time.Duration(float64(delay) * c.retryConfig.BackoffMultiplier)
				if delay > c.retryConfig.MaxDelay {
					delay = c.retryConfig.MaxDelay
				}
			}
		}

		// Создаем запрос
		req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewBuffer(data))
		if err != nil {
			return fmt.Errorf("ошибка создания запроса: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")

		// Отправляем запрос
		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("ошибка отправки запроса (попытка %d): %w", attempt+1, err)
			logger.Warn().
				Err(err).
				Int("attempt", attempt+1).
				Msg("HTTP request failed")
			continue
		}

		// Читаем тело ответа
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()

		// Проверяем статус ответа
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			logger.Info().
				Int("status_code", resp.StatusCode).
				Int("attempt", attempt+1).
				Msg("Message sent successfully")
			return nil
		}

		// Определяем, стоит ли повторять попытку
		shouldRetry := c.shouldRetry(resp.StatusCode)
		lastErr = fmt.Errorf("неожиданный код ответа: %d, тело: %s (попытка %d)",
			resp.StatusCode, string(body), attempt+1)

		if !shouldRetry {
			logger.Error().
				Int("status_code", resp.StatusCode).
				Str("response_body", string(body)).
				Msg("Non-retryable error, giving up")
			return lastErr
		}

		if readErr != nil {
			logger.Warn().Err(readErr).Msg("Error reading response body")
		}

		logger.Warn().
			Int("status_code", resp.StatusCode).
			Int("attempt", attempt+1).
			Str("response_body", string(body)).
			Msg("Retryable error, will retry")
	}

	logger.Error().
		Err(lastErr).
		Int("max_retries", c.retryConfig.MaxRetries).
		Msg("All retry attempts exhausted")
	return fmt.Errorf("все попытки исчерпаны: %w", lastErr)
}

// shouldRetry определяет, стоит ли повторять запрос для данного HTTP кода
func (c *Consumer) shouldRetry(statusCode int) bool {
	switch statusCode {
	case 400, 401, 403, 404, 422: // Client errors - не повторяем
		return false
	case 500, 502, 503, 504: // Server errors - повторяем
		return true
	default:
		return statusCode >= 500
	}
}

// updateStats обновляет статистику
func (c *Consumer) updateStats(isError bool, errorMsg string) {
	c.stats.mu.Lock()
	defer c.stats.mu.Unlock()
	
	if isError {
		c.stats.errorCount++
		c.stats.lastError = errorMsg
		c.stats.lastErrorTime = time.Now()
	} else {
		c.stats.processedCount++
	}
}

// Реализация интерфейса sarama.ConsumerGroupHandler
func (c *Consumer) Setup(sarama.ConsumerGroupSession) error {
	c.logger.Info().Msg("Consumer setup completed")
	close(c.ready)
	return nil
}

func (c *Consumer) Cleanup(sarama.ConsumerGroupSession) error {
	c.logger.Info().Msg("Consumer cleanup")
	c.ready = make(chan bool)
	return nil
}

func (c *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	c.logger.Info().
		Int32("partition", claim.Partition()).
		Msg("Starting to consume messages from partition")

	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				c.logger.Info().
					Int32("partition", claim.Partition()).
					Msg("Message channel closed")
				return nil
			}

			c.logger.Debug().
				Int32("partition", msg.Partition).
				Int64("offset", msg.Offset).
				Msg("Received message")

			// Отправляем сообщение в API с retry логикой
			if err := c.sendToAPI(session.Context(), msg.Value); err != nil {
				c.logger.Error().
					Err(err).
					Int32("partition", msg.Partition).
					Int64("offset", msg.Offset).
					Msg("Failed to process message")
				
				c.updateStats(true, err.Error())
				
				// НЕ делаем MarkMessage при ошибке
				// Offset НЕ будет сохранен, сообщение останется необработанным
				continue
			}

			// Помечаем сообщение как обработанное только при успехе
			session.MarkMessage(msg, "")
			session.Commit()
			
			c.updateStats(false, "")
			
			c.logger.Debug().
				Int32("partition", msg.Partition).
				Int64("offset", msg.Offset).
				Msg("Message processed and committed successfully")

		case <-session.Context().Done():
			c.logger.Info().
				Int32("partition", claim.Partition()).
				Msg("Session context cancelled")
			return nil
			
		case <-c.ctx.Done():
			c.logger.Info().
				Int32("partition", claim.Partition()).
				Msg("Consumer context cancelled")
			return nil
			
		case <-c.forceRebalance:
			c.logger.Info().
				Int32("partition", claim.Partition()).
				Msg("Force rebalance triggered, stopping current claim")
			return nil
		}
	}
}

func (c *Consumer) Start() error {
	c.logger.Info().
		Str("topic", c.topic).
		Str("group_id", c.groupID).
		Msg("Starting Kafka Consumer")

	// Запускаем мониторинг ENV переменной
	c.startEnvMonitor()

	// Основной цикл consumer'а
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()

		for {
			select {
			case <-c.ctx.Done():
				return
			default:
				if err := c.consumerGroup.Consume(c.ctx, []string{c.topic}, c); err != nil {
					if errors.Is(err, sarama.ErrClosedConsumerGroup) {
						return
					}
					c.logger.Error().Err(err).Msg("Error from consumer")
					time.Sleep(5 * time.Second)
				}
			}
		}
	}()

	// Обработка ошибок consumer group
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for {
			select {
			case err, ok := <-c.consumerGroup.Errors():
				if !ok {
					return
				}
				c.logger.Error().Err(err).Msg("Consumer group error")
				c.updateStats(true, err.Error())
			case <-c.ctx.Done():
				return
			}
		}
	}()

	// Ждем готовности consumer'а
	<-c.ready
	c.logger.Info().Msg("Kafka Consumer started successfully")
	return nil
}

func (c *Consumer) Stop() error {
	c.logger.Info().Msg("Stopping Kafka Consumer")

	// Отменяем контекст
	c.cancel()

	// Закрываем consumer group
	if err := c.consumerGroup.Close(); err != nil {
		c.logger.Error().Err(err).Msg("Error closing consumer group")
	}

	// Ждем завершения всех горутин
	c.wg.Wait()

	c.logger.Info().Msg("Kafka Consumer stopped successfully")
	return nil
}