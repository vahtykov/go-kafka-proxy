# Kafka Consumer Service для активно-пассивной конфигурации

Этот проект решает проблему дублирования чтения сообщений из Kafka в активно-пассивной конфигурации с двумя кластерами OpenShift.

## Проблема

В архитектуре с двумя ЦОД, где каждый имеет свой кластер OpenShift, сервисы из обоих кластеров одновременно читают сообщения из одного и того же Kafka топика, что приводит к дублированию обработки.

## Решения

### 1. Consumer Groups (Рекомендуемое)

**Принцип**: Kafka автоматически распределяет партиции топика между консьюмерами в одной группе.

**Преимущества**:
- Простота реализации
- Автоматическое переключение при сбоях
- Встроенная балансировка нагрузки
- Нет необходимости в дополнительной инфраструктуре

**Настройка**:
```go
config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
groupID := "my-service-consumer-group" // Одинаковый для всех экземпляров
```

### 2. Leader Election с Kubernetes

**Принцип**: Только один экземпляр сервиса в кластере активно читает из Kafka.

**Преимущества**:
- Полный контроль над активностью
- Быстрое переключение при сбоях
- Подходит для сложных сценариев

**Недостатки**:
- Более сложная реализация
- Требует RBAC настройки
- Дополнительная нагрузка на Kubernetes API

## Архитектура

```
┌─────────────────┐    ┌─────────────────┐
│   ЦОД 1         │    │   ЦОД 2         │
│ ┌─────────────┐ │    │ ┌─────────────┐ │
│ │ OpenShift   │ │    │ │ OpenShift   │ │
│ │ ┌─────────┐ │ │    │ │ ┌─────────┐ │ │
│ │ │Service A│ │ │    │ │ │Service B│ │ │
│ │ └─────────┘ │ │    │ │ └─────────┘ │ │
│ └─────────────┘ │    │ └─────────────┘ │
└─────────────────┘    └─────────────────┘
         │                       │
         └───────────┬───────────┘
                     │
              ┌─────────────┐
              │    Kafka    │
              │   Cluster   │
              └─────────────┘
```

## Компоненты

### 1. Kafka Consumer (`kafka_consumer_example.go`)
- Базовый консьюмер с поддержкой consumer groups
- Автоматическое переподключение
- Graceful shutdown

### 2. Leader Election (`leader_election.go`)
- Использует Kubernetes Lease API
- Автоматическое переключение лидерства
- Интеграция с Kafka consumer

### 3. Health Check (`health_check.go`)
- HTTP endpoints для проверки здоровья
- Мониторинг компонентов
- Kubernetes probes

## Развертывание

### 1. Сборка образа

```bash
docker build -t your-registry/kafka-consumer-service:latest .
docker push your-registry/kafka-consumer-service:latest
```

### 2. Применение манифестов

```bash
# Основное развертывание
kubectl apply -f openshift-deployment.yaml

# Мониторинг (опционально)
kubectl apply -f monitoring-setup.yaml
```

### 3. Настройка переменных окружения

Обновите в `openshift-deployment.yaml`:
- `KAFKA_BROKERS` - адреса брокеров Kafka
- `KAFKA_GROUP_ID` - **ВАЖНО**: одинаковый для всех кластеров
- `KAFKA_TOPIC` - имя топика

## Конфигурация

### Consumer Groups подход

```yaml
env:
- name: KAFKA_GROUP_ID
  value: "my-service-consumer-group"  # Одинаковый в обоих кластерах
```

### Leader Election подход

```yaml
env:
- name: LEADER_ELECTION_LOCK
  value: "kafka-consumer-leader"
- name: POD_NAME
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
```

## Мониторинг

### Health Check endpoints

- `GET /health` - Общее состояние сервиса
- `GET /ready` - Готовность к приему трафика (Kubernetes readiness)
- `GET /live` - Проверка жизнеспособности (Kubernetes liveness)

### Prometheus метрики

Сервис экспортирует метрики для мониторинга:
- Количество обработанных сообщений
- Лаг консьюмера
- Статус лидерства

## Рекомендации

### 1. Используйте Consumer Groups

Для большинства случаев достаточно правильно настроенных consumer groups:

```go
groupID := "my-service-consumer-group" // Одинаковый везде
config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
```

### 2. Настройте мониторинг

- Мониторьте лаг консьюмера
- Отслеживайте количество активных консьюмеров
- Настройте алерты на сбои

### 3. Обеспечьте идемпотентность

Даже с правильной настройкой возможны дубли сообщений:

```go
func processMessage(message *sarama.ConsumerMessage) error {
    // Проверяем, не обрабатывали ли уже это сообщение
    if isAlreadyProcessed(message.Key) {
        return nil // Пропускаем
    }
    
    // Обрабатываем сообщение
    return sendToRestAPI(message.Value)
}
```

### 4. Настройте правильные timeouts

```go
config.Consumer.Group.Session.Timeout = 10 * time.Second
config.Consumer.Group.Heartbeat.Interval = 3 * time.Second
config.Consumer.MaxProcessingTime = 5 * time.Second
```

## Тестирование

### Локальное тестирование

```bash
# Запуск с consumer groups
export KAFKA_GROUP_ID="test-group"
export KAFKA_BROKERS="localhost:9092"
export KAFKA_TOPIC="test-topic"
go run kafka_consumer_example.go

# Запуск с leader election (требует Kubernetes)
export LEADER_ELECTION_LOCK="test-lock"
export POD_NAME="test-pod"
export POD_NAMESPACE="default"
go run leader_election.go
```

### Тестирование переключения

1. Запустите два экземпляра сервиса
2. Проверьте, что только один читает сообщения
3. Остановите активный экземпляр
4. Убедитесь, что второй экземпляр начал читать

## Troubleshooting

### Проблема: Оба сервиса читают сообщения

**Решение**: Проверьте, что `KAFKA_GROUP_ID` одинаковый в обоих кластерах.

### Проблема: Сообщения не обрабатываются после переключения

**Решение**: Проверьте настройки session timeout и heartbeat interval.

### Проблема: Leader election не работает

**Решение**: Проверьте RBAC права на работу с Lease ресурсами.

## Производительность

- Consumer groups масштабируются автоматически
- Количество консьюмеров не должно превышать количество партиций
- Для высокой нагрузки увеличьте количество партиций топика

## Безопасность

- Используйте RBAC для ограничения доступа к Kubernetes API
- Настройте NetworkPolicy для ограничения сетевого трафика
- Используйте ServiceAccount с минимальными правами