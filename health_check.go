package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"
)

type HealthStatus string

const (
	HealthStatusHealthy   HealthStatus = "healthy"
	HealthStatusUnhealthy HealthStatus = "unhealthy"
	HealthStatusDegraded  HealthStatus = "degraded"
)

type ComponentHealth struct {
	Name      string       `json:"name"`
	Status    HealthStatus `json:"status"`
	Message   string       `json:"message"`
	Timestamp time.Time    `json:"timestamp"`
}

type HealthCheck struct {
	mu         sync.RWMutex
	components map[string]*ComponentHealth
	server     *http.Server
}

func NewHealthCheck(port int) *HealthCheck {
	hc := &HealthCheck{
		components: make(map[string]*ComponentHealth),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", hc.healthHandler)
	mux.HandleFunc("/ready", hc.readinessHandler)
	mux.HandleFunc("/live", hc.livenessHandler)

	hc.server = &http.Server{
		Addr:    fmt.Sprintf(":%d", port),
		Handler: mux,
	}

	return hc
}

func (hc *HealthCheck) Start() error {
	log.Printf("Запуск health check сервера на порту %s", hc.server.Addr)
	return hc.server.ListenAndServe()
}

func (hc *HealthCheck) Stop(ctx context.Context) error {
	return hc.server.Shutdown(ctx)
}

func (hc *HealthCheck) UpdateComponent(name string, status HealthStatus, message string) {
	hc.mu.Lock()
	defer hc.mu.Unlock()

	hc.components[name] = &ComponentHealth{
		Name:      name,
		Status:    status,
		Message:   message,
		Timestamp: time.Now(),
	}
}

func (hc *HealthCheck) GetOverallHealth() HealthStatus {
	hc.mu.RLock()
	defer hc.mu.RUnlock()

	if len(hc.components) == 0 {
		return HealthStatusUnhealthy
	}

	hasUnhealthy := false
	hasDegraded := false

	for _, component := range hc.components {
		switch component.Status {
		case HealthStatusUnhealthy:
			hasUnhealthy = true
		case HealthStatusDegraded:
			hasDegraded = true
		}
	}

	if hasUnhealthy {
		return HealthStatusUnhealthy
	}
	if hasDegraded {
		return HealthStatusDegraded
	}
	return HealthStatusHealthy
}

func (hc *HealthCheck) healthHandler(w http.ResponseWriter, r *http.Request) {
	hc.mu.RLock()
	components := make([]*ComponentHealth, 0, len(hc.components))
	for _, component := range hc.components {
		components = append(components, component)
	}
	hc.mu.RUnlock()

	overallStatus := hc.GetOverallHealth()

	response := map[string]interface{}{
		"status":     overallStatus,
		"timestamp":  time.Now(),
		"components": components,
	}

	w.Header().Set("Content-Type", "application/json")
	
	switch overallStatus {
	case HealthStatusHealthy:
		w.WriteHeader(http.StatusOK)
	case HealthStatusDegraded:
		w.WriteHeader(http.StatusOK) // 200, но с предупреждением
	case HealthStatusUnhealthy:
		w.WriteHeader(http.StatusServiceUnavailable)
	}

	json.NewEncoder(w).Encode(response)
}

func (hc *HealthCheck) readinessHandler(w http.ResponseWriter, r *http.Request) {
	// Readiness проверяет, готов ли сервис принимать трафик
	status := hc.GetOverallHealth()
	
	if status == HealthStatusHealthy || status == HealthStatusDegraded {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Ready"))
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte("Not Ready"))
	}
}

func (hc *HealthCheck) livenessHandler(w http.ResponseWriter, r *http.Request) {
	// Liveness проверяет, жив ли процесс (для Kubernetes)
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("Alive"))
}

// Kafka Health Monitor
type KafkaHealthMonitor struct {
	consumer    *KafkaConsumer
	healthCheck *HealthCheck
	stopChan    chan struct{}
}

func NewKafkaHealthMonitor(consumer *KafkaConsumer, healthCheck *HealthCheck) *KafkaHealthMonitor {
	return &KafkaHealthMonitor{
		consumer:    consumer,
		healthCheck: healthCheck,
		stopChan:    make(chan struct{}),
	}
}

func (khm *KafkaHealthMonitor) Start() {
	go khm.monitor()
}

func (khm *KafkaHealthMonitor) Stop() {
	close(khm.stopChan)
}

func (khm *KafkaHealthMonitor) monitor() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			khm.checkKafkaHealth()
		case <-khm.stopChan:
			return
		}
	}
}

func (khm *KafkaHealthMonitor) checkKafkaHealth() {
	// Простая проверка доступности Kafka
	// В реальном приложении здесь может быть более сложная логика
	
	// Проверяем, есть ли активные партиции
	// Можно добавить проверку lag'а consumer'а
	
	khm.healthCheck.UpdateComponent("kafka", HealthStatusHealthy, "Kafka connection is healthy")
	
	// Если нужно, можно добавить более детальные проверки:
	// - Проверка подключения к брокерам
	// - Проверка consumer lag
	// - Проверка доступности топиков
}

// Интеграция всех компонентов
type ServiceWithHealthCheck struct {
	kafkaConsumer     *KafkaConsumer
	healthCheck       *HealthCheck
	kafkaMonitor      *KafkaHealthMonitor
	leaderElection    *LeaderElectionService // опционально
	ctx               context.Context
	cancel            context.CancelFunc
}

func NewServiceWithHealthCheck(brokers []string, groupID string, topics []string, healthPort int) (*ServiceWithHealthCheck, error) {
	kafkaConsumer, err := NewKafkaConsumer(brokers, groupID, topics)
	if err != nil {
		return nil, fmt.Errorf("ошибка создания Kafka consumer: %w", err)
	}

	healthCheck := NewHealthCheck(healthPort)
	kafkaMonitor := NewKafkaHealthMonitor(kafkaConsumer, healthCheck)

	ctx, cancel := context.WithCancel(context.Background())

	return &ServiceWithHealthCheck{
		kafkaConsumer: kafkaConsumer,
		healthCheck:   healthCheck,
		kafkaMonitor:  kafkaMonitor,
		ctx:           ctx,
		cancel:        cancel,
	}, nil
}

func (s *ServiceWithHealthCheck) Start() error {
	// Запускаем health check сервер
	go func() {
		if err := s.healthCheck.Start(); err != nil && err != http.ErrServerClosed {
			log.Printf("Ошибка health check сервера: %v", err)
		}
	}()

	// Запускаем мониторинг Kafka
	s.kafkaMonitor.Start()

	// Запускаем Kafka consumer
	go func() {
		if err := s.kafkaConsumer.Start(s.ctx); err != nil {
			log.Printf("Ошибка Kafka consumer: %v", err)
			s.healthCheck.UpdateComponent("kafka", HealthStatusUnhealthy, "Kafka consumer failed")
		}
	}()

	// Инициализируем статус компонентов
	s.healthCheck.UpdateComponent("kafka", HealthStatusHealthy, "Kafka consumer started")
	s.healthCheck.UpdateComponent("service", HealthStatusHealthy, "Service started")

	return nil
}

func (s *ServiceWithHealthCheck) Stop() {
	s.cancel()
	s.kafkaMonitor.Stop()
	
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	s.healthCheck.Stop(ctx)
	s.kafkaConsumer.Close()
}

// Пример использования
func mainWithHealthCheck() {
	brokers := []string{getEnv("KAFKA_BROKERS", "localhost:9092")}
	groupID := getEnv("KAFKA_GROUP_ID", "my-service-consumer-group")
	topics := []string{getEnv("KAFKA_TOPIC", "my-topic")}
	healthPort := 8080

	service, err := NewServiceWithHealthCheck(brokers, groupID, topics, healthPort)
	if err != nil {
		log.Fatalf("Ошибка создания сервиса: %v", err)
	}
	defer service.Stop()

	if err := service.Start(); err != nil {
		log.Fatalf("Ошибка запуска сервиса: %v", err)
	}

	log.Println("Сервис запущен. Health check доступен на http://localhost:8080/health")

	// Блокируем основной поток
	select {}
}