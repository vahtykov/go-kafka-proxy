package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func TestConsumer_sendToAPI(t *testing.T) {
	logger := zerolog.Nop() // Отключаем логирование в тестах

	// Создаем тестовый HTTP сервер
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Проверяем метод и путь
		validRoutes := map[string]map[string]bool{
			"PUT": {
				"/release/save": true,
				"/plan/save":    true,
			},
			"PATCH": {
				"/release/update": true,
				"/plan/update":    true,
			},
		}

		if methods, ok := validRoutes[r.Method]; ok {
			if methods[r.URL.Path] {
				w.WriteHeader(http.StatusOK)
				w.Write([]byte(`{"status":"success"}`))
				return
			}
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()

	consumer := &Consumer{
		serviceURL: server.URL,
		httpClient: &http.Client{Timeout: 5 * time.Second},
		logger:     logger,
		retryConfig: RetryConfig{
			MaxRetries:        2,
			InitialDelay:      10 * time.Millisecond,
			MaxDelay:          1 * time.Second,
			BackoffMultiplier: 2.0,
		},
	}

	tests := []struct {
		name        string
		messageData []byte
		expectError bool
	}{
		{
			name: "valid release create message",
			messageData: []byte(`{
				"suitCode": "release",
				"eventType": "create",
				"payload": {"code": "REL-001"}
			}`),
			expectError: false,
		},
		{
			name: "valid plan update message",
			messageData: []byte(`{
				"suitCode": "plan",
				"eventType": "update",
				"payload": {"code": "PLAN-001"}
			}`),
			expectError: false,
		},
		{
			name: "unsupported message type",
			messageData: []byte(`{
				"suitCode": "unknown",
				"eventType": "create"
			}`),
			expectError: true,
		},
		{
			name:        "invalid json",
			messageData: []byte(`invalid json`),
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			err := consumer.sendToAPI(ctx, tt.messageData)

			if tt.expectError && err == nil {
				t.Errorf("Expected error but got none")
			}
			if !tt.expectError && err != nil {
				t.Errorf("Expected no error but got: %v", err)
			}
		})
	}
}

func TestConsumer_sendWithRetry(t *testing.T) {
	logger := zerolog.Nop()

	callCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		if callCount <= 2 {
			// Первые 2 вызова возвращают 500 (server error)
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte(`{"error":"server error"}`))
		} else {
			// Третий вызов успешный
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(`{"status":"success"}`))
		}
	}))
	defer server.Close()

	consumer := &Consumer{
		serviceURL: server.URL,
		httpClient: &http.Client{Timeout: 5 * time.Second},
		logger:     logger,
		retryConfig: RetryConfig{
			MaxRetries:        3,
			InitialDelay:      10 * time.Millisecond,
			MaxDelay:          1 * time.Second,
			BackoffMultiplier: 2.0,
		},
	}

	ctx := context.Background()
	err := consumer.sendWithRetry(ctx, "PUT", server.URL+"/test", []byte(`{"test":"data"}`), "test", "create")

	if err != nil {
		t.Errorf("Expected success after retries but got error: %v", err)
	}

	if callCount != 3 {
		t.Errorf("Expected 3 calls but got %d", callCount)
	}
}

func TestConsumer_shouldRetry(t *testing.T) {
	consumer := &Consumer{}

	tests := []struct {
		statusCode  int
		shouldRetry bool
	}{
		{200, false}, // Success - no retry needed
		{400, false}, // Bad Request - client error
		{401, false}, // Unauthorized - client error
		{403, false}, // Forbidden - client error
		{404, false}, // Not Found - client error
		{422, false}, // Unprocessable Entity - client error
		{500, true},  // Internal Server Error - server error
		{502, true},  // Bad Gateway - server error
		{503, true},  // Service Unavailable - server error
		{504, true},  // Gateway Timeout - server error
		{599, true},  // Custom server error
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("status_%d", tt.statusCode), func(t *testing.T) {
			result := consumer.shouldRetry(tt.statusCode)
			if result != tt.shouldRetry {
				t.Errorf("shouldRetry(%d) = %v, want %v", tt.statusCode, result, tt.shouldRetry)
			}
		})
	}
}

func TestConsumer_triggerRebalance(t *testing.T) {
	logger := zerolog.Nop()

	consumer := &Consumer{
		forceRebalance: make(chan struct{}, 1),
		logger:         logger,
	}

	// Первый вызов должен быть успешным
	err := consumer.triggerRebalance()
	if err != nil {
		t.Errorf("Expected no error but got: %v", err)
	}

	// Второй вызов должен вернуть ошибку (канал заполнен)
	err = consumer.triggerRebalance()
	if err == nil {
		t.Errorf("Expected error but got none")
	}

	// Очищаем канал
	<-consumer.forceRebalance

	// Теперь снова должен работать
	err = consumer.triggerRebalance()
	if err != nil {
		t.Errorf("Expected no error after clearing channel but got: %v", err)
	}
}

func TestConsumer_checkEnvTrigger(t *testing.T) {
	logger := zerolog.Nop()

	consumer := &Consumer{
		forceRebalance: make(chan struct{}, 1),
		logger:         logger,
		lastEnvValue:   "initial-value",
	}

	// Устанавливаем ENV переменную
	os.Setenv("KAFKA_FORCE_RETRY", "new-value")
	defer os.Unsetenv("KAFKA_FORCE_RETRY")

	// Проверяем триггер
	consumer.checkEnvTrigger()

	// Проверяем, что значение обновилось
	if consumer.lastEnvValue != "new-value" {
		t.Errorf("Expected lastEnvValue='new-value' but got '%s'", consumer.lastEnvValue)
	}

	// Проверяем, что rebalance был вызван
	select {
	case <-consumer.forceRebalance:
		// OK, rebalance был вызван
	default:
		t.Errorf("Expected rebalance to be triggered")
	}

	// Повторный вызов с тем же значением не должен ничего делать
	consumer.checkEnvTrigger()

	// Канал должен быть пустым
	select {
	case <-consumer.forceRebalance:
		t.Errorf("Expected no additional rebalance trigger")
	default:
		// OK, дополнительный rebalance не был вызван
	}
}

func TestConsumer_GetStats(t *testing.T) {
	logger := zerolog.Nop()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	consumer := &Consumer{
		topic:   "test-topic",
		groupID: "test-group",
		logger:  logger,
		ready:   make(chan bool),
		ctx:     ctx,
		cancel:  cancel,
	}

	// Обновляем статистику
	consumer.updateStats(false, "")
	consumer.updateStats(false, "")
	consumer.updateStats(true, "test error")

	stats := consumer.GetStats()

	if stats.ProcessedCount != 2 {
		t.Errorf("Expected ProcessedCount=2 but got %d", stats.ProcessedCount)
	}

	if stats.ErrorCount != 1 {
		t.Errorf("Expected ErrorCount=1 but got %d", stats.ErrorCount)
	}

	if stats.LastError != "test error" {
		t.Errorf("Expected LastError='test error' but got '%s'", stats.LastError)
	}

	if stats.Topic != "test-topic" {
		t.Errorf("Expected Topic='test-topic' but got '%s'", stats.Topic)
	}

	if stats.GroupID != "test-group" {
		t.Errorf("Expected GroupID='test-group' but got '%s'", stats.GroupID)
	}
}

func TestMessageRouting(t *testing.T) {
	logger := zerolog.Nop()

	tests := []struct {
		suitCode       string
		eventType      string
		expectedMethod string
		expectedPath   string
		expectError    bool
	}{
		{"release", "create", "PUT", "/release/save", false},
		{"release", "update", "PATCH", "/release/update", false},
		{"plan", "create", "PUT", "/plan/save", false},
		{"plan", "update", "PATCH", "/plan/update", false},
		{"unknown", "create", "", "", true},
		{"release", "delete", "", "", true},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s_%s", tt.suitCode, tt.eventType), func(t *testing.T) {
			var actualMethod, actualPath string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				actualMethod = r.Method
				actualPath = r.URL.Path
				w.WriteHeader(http.StatusOK)
			}))
			defer server.Close()

			consumer := &Consumer{
				serviceURL: server.URL,
				httpClient: &http.Client{Timeout: 5 * time.Second},
				logger:     logger,
				retryConfig: RetryConfig{
					MaxRetries:   1,
					InitialDelay: 10 * time.Millisecond,
				},
			}

			messageData, _ := json.Marshal(map[string]interface{}{
				"suitCode":  tt.suitCode,
				"eventType": tt.eventType,
				"payload":   map[string]string{"code": "TEST-001"},
			})

			err := consumer.sendToAPI(context.Background(), messageData)

			if tt.expectError && err == nil {
				t.Errorf("Expected error but got none")
			}
			if !tt.expectError && err != nil {
				t.Errorf("Expected no error but got: %v", err)
			}
			if !tt.expectError {
				if actualMethod != tt.expectedMethod {
					t.Errorf("Expected method %s but got %s", tt.expectedMethod, actualMethod)
				}
				if actualPath != tt.expectedPath {
					t.Errorf("Expected path %s but got %s", tt.expectedPath, actualPath)
				}
			}
		})
	}
}
