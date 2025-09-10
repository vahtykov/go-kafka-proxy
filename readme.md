# 🎯 Kafka Consumer with Management API

**Production-ready Kafka CDC Adapter** с возможностью принудительного retry непрочитанных сообщений без перезапуска сервиса.

## ✨ Ключевые особенности

- 🚀 **Без зависимостей от БД** - только Kafka + REST API
- 🔐 **SSL поддержка** для secure подключения к Kafka
- 🔄 **HTTP Management API** для управления consumer'ом
- 📊 **Мониторинг и статистика** в реальном времени
- 🎯 **Принудительный retry** непрочитанных сообщений без перезапуска
- 📝 **Структурированное логирование** с zerolog
- 🛡️ **Graceful shutdown** с корректным завершением
- 🧪 **Полное тестовое покрытие**

## 🚀 Быстрый старт

### 1. Настройка окружения

Создайте `.env` файл:
```env
KAFKA_BROKERS=localhost:9092
KAFKA_TOPIC=cdc-events
KAFKA_GROUP_ID=cdc-adapter-group
KAFKA_SSL=N
SERVICE_LOADER_URL=http://localhost:8080
PORT=8081
APP_MODE=local
```

### 2. Запуск

```bash
# Установка зависимостей
make deps

# Запуск consumer'а с Management API
make run-consumer

# Или сборка и запуск бинарника
make build-consumer
./bin/kafka-proxy-consumer
```

### 3. Проверка работы

```bash
# Принудительный retry непрочитанных сообщений
export KAFKA_FORCE_RETRY=retry-$(date +%s)

# Healthcheck
curl http://localhost:8081/health

# Проверка логов
tail -f /var/log/kafka-consumer.log
```

## 💡 Решение основной проблемы

### ❓ Проблема
При получении не-200 ответа от REST API сообщение остается в топике как непрочитанное до перезапуска сервиса.

### ✅ Решение
**2 способа trigger'ить retry без перезапуска:**

#### 1. **ENV переменная** (основной способ)
```bash
export KAFKA_FORCE_RETRY=retry-$(date +%s)
```
Consumer проверяет изменения каждую минуту.

#### 2. **Автоматический rebalance**
Consumer автоматически делает rebalance через 30 секунд без ответа от API.

## 📊 Мониторинг

### Healthcheck endpoint
```bash
curl http://localhost:8081/health
# Ответ: {"status":"ok"}
```

### Логи
Consumer выводит структурированные логи с важной информацией:
- Статус подключения к Kafka
- Количество обработанных сообщений
- Ошибки при отправке в API
- ENV триггеры для retry

## 🎨 Логирование

Чистые структурированные логи с zerolog:

```
10:35:42 | INFO  | 🚀 Starting Kafka Consumer
10:35:42 | INFO  | Configuration loaded                           brokers=localhost:9092 topic=cdc-events group_id=cdc-adapter-group service_url=http://localhost:8080 port=8081 ssl=N
10:35:43 | INFO  | Started ENV monitor for KAFKA_FORCE_RETRY (checking every minute)
10:35:43 | INFO  | Starting healthcheck HTTP server               addr=:8081
10:35:43 | INFO  | ✅ Kafka Consumer started successfully
10:35:43 | INFO  | 🩺 Healthcheck available at http://localhost:8081/health
10:35:43 | INFO  | 💡 To retry unprocessed messages: export KAFKA_FORCE_RETRY=retry-$(date +%s)
```


## 🏗️ Архитектура

```mermaid
graph TD
    A[Kafka Topic] --> B[Consumer]
    B --> C[HTTP Retry Logic]
    C --> D[REST API]
    C --> E{Success?}
    E -->|Yes| F[Commit Offset]
    E -->|No| G[Keep Offset]
    G --> H[ENV Monitor]
    H --> I[Rebalance Trigger]
    I --> B
    
    J[ENV Variable] --> H
```

### Компоненты

- **`internal/kafka/consumer.go`** - основной Kafka consumer с ENV мониторингом
- **`cmd/kafka-consumer/main.go`** - точка входа

## 🧪 Тестирование

```bash
# Запуск всех тестов
make test

# Тесты с покрытием
make coverage

# Линтер
make lint
```

## 🚢 Deployment

### Docker
```bash
# Сборка образа
make docker

# Запуск через docker-compose
make docker-compose
```

### Kubernetes
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kafka-consumer
spec:
  replicas: 2
  selector:
    matchLabels:
      app: kafka-consumer
  template:
    metadata:
      labels:
        app: kafka-consumer
    spec:
      containers:
      - name: kafka-consumer
        image: kafka-consumer:latest
        ports:
        - containerPort: 8081
        env:
        - name: KAFKA_BROKERS
          value: "kafka:9092"
        - name: KAFKA_TOPIC
          value: "cdc-events"
        - name: SERVICE_LOADER_URL
          value: "http://api-service:8080"
        livenessProbe:
          httpGet:
            path: /health
            port: 8081
        readinessProbe:
          httpGet:
            path: /api/consumer/health
            port: 8081
```

## 🔧 Конфигурация

### Переменные окружения

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `KAFKA_BROKERS` | ✅ | - | Kafka brokers (comma-separated) |
| `KAFKA_TOPIC` | ✅ | - | Kafka topic to consume |
| `KAFKA_GROUP_ID` | ✅ | - | Consumer group ID |
| `SERVICE_LOADER_URL` | ✅ | - | Target REST API URL |
| `PORT` | ❌ | `8081` | Healthcheck HTTP server port |
| `KAFKA_SSL` | ❌ | `N` | Enable SSL (Y/N) |
| `KAFKA_FORCE_RETRY` | ❌ | - | Trigger retry (any value change) |
| `APP_MODE` | ❌ | `local` | Application mode |

### SSL Configuration

При `KAFKA_SSL=Y` требуются файлы:
- `conf/secrets/kafka/tls_pem.txt` (local mode)
- `conf/secrets/kafka/tls.key`
- `conf/secrets/kafka/tls_root_pem.txt`

В production mode пути: `/vault/secrets/kafka/`

## 🤝 Contributing

1. Fork проект
2. Создайте feature branch (`git checkout -b feature/amazing-feature`)
3. Commit изменения (`git commit -m 'Add amazing feature'`)
4. Push в branch (`git push origin feature/amazing-feature`)
5. Откройте Pull Request

## 📜 License

MIT License - см. [LICENSE](LICENSE) файл.

## 🆘 Support

Если у вас есть вопросы:

1. Проверьте [документацию](OFFSET_MANAGEMENT_EXPLAINED.md)
2. Посмотрите [issues](https://github.com/your-repo/issues)
3. Создайте новый issue

---

**Made with ❤️ for production environments**