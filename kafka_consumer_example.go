package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Shopify/sarama"
)

type KafkaConsumer struct {
	consumer sarama.ConsumerGroup
	topics   []string
	groupID  string
}

// ConsumerGroupHandler реализует sarama.ConsumerGroupHandler
type ConsumerGroupHandler struct {
	ready chan bool
}

func (h *ConsumerGroupHandler) Setup(sarama.ConsumerGroupSession) error {
	close(h.ready)
	return nil
}

func (h *ConsumerGroupHandler) Cleanup(sarama.ConsumerGroupSession) error {
	return nil
}

func (h *ConsumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for message := range claim.Messages() {
		log.Printf("Получено сообщение: topic=%s partition=%d offset=%d key=%s value=%s",
			message.Topic, message.Partition, message.Offset, string(message.Key), string(message.Value))
		
		// Здесь ваша бизнес-логика обработки сообщения
		if err := processMessage(message); err != nil {
			log.Printf("Ошибка обработки сообщения: %v", err)
			// В зависимости от стратегии можно пропустить или повторить
			continue
		}
		
		// Подтверждаем обработку сообщения
		session.MarkMessage(message, "")
	}
	return nil
}

func processMessage(message *sarama.ConsumerMessage) error {
	// Имитация отправки в REST API
	log.Printf("Отправка сообщения в REST API: %s", string(message.Value))
	
	// Здесь должен быть ваш HTTP клиент для отправки в другой сервис
	// httpClient.Post("http://your-service/api/messages", "application/json", bytes.NewReader(message.Value))
	
	return nil
}

func NewKafkaConsumer(brokers []string, groupID string, topics []string) (*KafkaConsumer, error) {
	config := sarama.NewConfig()
	config.Version = sarama.V2_8_0_0
	
	// Важные настройки для consumer group
	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
	config.Consumer.Offsets.Initial = sarama.OffsetNewest
	config.Consumer.Group.Session.Timeout = 10 * time.Second
	config.Consumer.Group.Heartbeat.Interval = 3 * time.Second
	
	// Настройки для надежности
	config.Consumer.Return.Errors = true
	config.Consumer.Offsets.AutoCommit.Enable = true
	config.Consumer.Offsets.AutoCommit.Interval = 1 * time.Second

	consumer, err := sarama.NewConsumerGroup(brokers, groupID, config)
	if err != nil {
		return nil, fmt.Errorf("ошибка создания consumer group: %w", err)
	}

	return &KafkaConsumer{
		consumer: consumer,
		topics:   topics,
		groupID:  groupID,
	}, nil
}

func (kc *KafkaConsumer) Start(ctx context.Context) error {
	handler := &ConsumerGroupHandler{
		ready: make(chan bool),
	}

	go func() {
		for {
			// Consume должен быть вызван в цикле, так как consumer group может быть rebalanced
			if err := kc.consumer.Consume(ctx, kc.topics, handler); err != nil {
				log.Printf("Ошибка consumer group: %v", err)
			}
			
			// Проверяем, не был ли отменен контекст
			if ctx.Err() != nil {
				return
			}
			
			handler.ready = make(chan bool)
		}
	}()

	<-handler.ready
	log.Printf("Kafka consumer запущен для группы %s", kc.groupID)
	
	// Обработка ошибок
	go func() {
		for err := range kc.consumer.Errors() {
			log.Printf("Consumer error: %v", err)
		}
	}()

	return nil
}

func (kc *KafkaConsumer) Close() error {
	return kc.consumer.Close()
}

func main() {
	// Конфигурация из переменных окружения
	brokers := []string{
		getEnv("KAFKA_BROKERS", "localhost:9092"),
	}
	groupID := getEnv("KAFKA_GROUP_ID", "my-service-consumer-group") // ВАЖНО: одинаковый для всех экземпляров
	topics := []string{
		getEnv("KAFKA_TOPIC", "my-topic"),
	}

	consumer, err := NewKafkaConsumer(brokers, groupID, topics)
	if err != nil {
		log.Fatalf("Ошибка создания Kafka consumer: %v", err)
	}
	defer consumer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := consumer.Start(ctx); err != nil {
		log.Fatalf("Ошибка запуска consumer: %v", err)
	}

	// Graceful shutdown
	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGINT, syscall.SIGTERM)
	
	<-sigterm
	log.Println("Получен сигнал завершения, останавливаем consumer...")
	cancel()
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}