package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

type LeaderElectionService struct {
	client    kubernetes.Interface
	namespace string
	podName   string
	lockName  string
	isLeader  bool
	
	// Каналы для управления состоянием
	leadershipChan chan bool
	stopChan       chan struct{}
}

func NewLeaderElectionService(namespace, lockName string) (*LeaderElectionService, error) {
	// Получаем конфигурацию для in-cluster клиента
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("ошибка получения in-cluster конфигурации: %w", err)
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("ошибка создания Kubernetes клиента: %w", err)
	}

	podName := os.Getenv("POD_NAME")
	if podName == "" {
		return nil, fmt.Errorf("переменная окружения POD_NAME не установлена")
	}

	return &LeaderElectionService{
		client:         clientset,
		namespace:      namespace,
		podName:        podName,
		lockName:       lockName,
		leadershipChan: make(chan bool, 1),
		stopChan:       make(chan struct{}),
	}, nil
}

func (les *LeaderElectionService) Start(ctx context.Context) error {
	lock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Name:      les.lockName,
			Namespace: les.namespace,
		},
		Client: les.client.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: les.podName,
		},
	}

	leaderelection.RunOrDie(ctx, leaderelection.LeaderElectionConfig{
		Lock:            lock,
		ReleaseOnCancel: true,
		LeaseDuration:   15 * time.Second,
		RenewDeadline:   10 * time.Second,
		RetryPeriod:     2 * time.Second,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(ctx context.Context) {
				log.Printf("Под %s стал лидером", les.podName)
				les.isLeader = true
				select {
				case les.leadershipChan <- true:
				default:
				}
			},
			OnStoppedLeading: func() {
				log.Printf("Под %s потерял лидерство", les.podName)
				les.isLeader = false
				select {
				case les.leadershipChan <- false:
				default:
				}
			},
			OnNewLeader: func(identity string) {
				if identity == les.podName {
					return
				}
				log.Printf("Новый лидер: %s", identity)
			},
		},
	})

	return nil
}

func (les *LeaderElectionService) IsLeader() bool {
	return les.isLeader
}

func (les *LeaderElectionService) LeadershipChannel() <-chan bool {
	return les.leadershipChan
}

func (les *LeaderElectionService) Stop() {
	close(les.stopChan)
}

// Интеграция с Kafka consumer
type LeaderAwareKafkaConsumer struct {
	kafkaConsumer     *KafkaConsumer
	leaderElection    *LeaderElectionService
	ctx               context.Context
	cancel            context.CancelFunc
	consumerRunning   bool
}

func NewLeaderAwareKafkaConsumer(brokers []string, groupID string, topics []string, namespace, lockName string) (*LeaderAwareKafkaConsumer, error) {
	kafkaConsumer, err := NewKafkaConsumer(brokers, groupID, topics)
	if err != nil {
		return nil, fmt.Errorf("ошибка создания Kafka consumer: %w", err)
	}

	leaderElection, err := NewLeaderElectionService(namespace, lockName)
	if err != nil {
		return nil, fmt.Errorf("ошибка создания leader election service: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &LeaderAwareKafkaConsumer{
		kafkaConsumer:  kafkaConsumer,
		leaderElection: leaderElection,
		ctx:            ctx,
		cancel:         cancel,
	}, nil
}

func (lac *LeaderAwareKafkaConsumer) Start() error {
	// Запускаем leader election
	go func() {
		if err := lac.leaderElection.Start(lac.ctx); err != nil {
			log.Printf("Ошибка leader election: %v", err)
		}
	}()

	// Мониторим изменения лидерства
	go func() {
		for {
			select {
			case isLeader := <-lac.leaderElection.LeadershipChannel():
				if isLeader && !lac.consumerRunning {
					// Стали лидером - запускаем Kafka consumer
					log.Println("Запускаем Kafka consumer (стали лидером)")
					consumerCtx, consumerCancel := context.WithCancel(lac.ctx)
					go func() {
						defer consumerCancel()
						if err := lac.kafkaConsumer.Start(consumerCtx); err != nil {
							log.Printf("Ошибка запуска Kafka consumer: %v", err)
						}
					}()
					lac.consumerRunning = true
				} else if !isLeader && lac.consumerRunning {
					// Потеряли лидерство - останавливаем Kafka consumer
					log.Println("Останавливаем Kafka consumer (потеряли лидерство)")
					lac.consumerRunning = false
					// Consumer остановится сам при отмене контекста
				}
			case <-lac.ctx.Done():
				return
			}
		}
	}()

	return nil
}

func (lac *LeaderAwareKafkaConsumer) Stop() {
	lac.cancel()
	lac.leaderElection.Stop()
	lac.kafkaConsumer.Close()
}

// Пример использования
func mainWithLeaderElection() {
	namespace := getEnv("POD_NAMESPACE", "default")
	lockName := getEnv("LEADER_ELECTION_LOCK", "kafka-consumer-leader")
	
	brokers := []string{getEnv("KAFKA_BROKERS", "localhost:9092")}
	groupID := getEnv("KAFKA_GROUP_ID", "my-service-consumer-group")
	topics := []string{getEnv("KAFKA_TOPIC", "my-topic")}

	consumer, err := NewLeaderAwareKafkaConsumer(brokers, groupID, topics, namespace, lockName)
	if err != nil {
		log.Fatalf("Ошибка создания leader-aware consumer: %v", err)
	}
	defer consumer.Stop()

	if err := consumer.Start(); err != nil {
		log.Fatalf("Ошибка запуска consumer: %v", err)
	}

	// Блокируем основной поток
	select {}
}