package publisher

import (
	"context"
	"net"
	"strconv"
	"time"

	"github.com/concert-platform/internal/domain"
	"github.com/segmentio/kafka-go"
)

type kafkaPublisher struct {
	purchaseWriter *kafka.Writer
	availWriter    *kafka.Writer
}

func NewKafkaPublisher(brokers []string) domain.EventPublisher {
	purchaseWriter := &kafka.Writer{
		Addr:     kafka.TCP(brokers...),
		Topic:    "purchase-requests",
		Balancer: &kafka.LeastBytes{},
	}

	availWriter := &kafka.Writer{
		Addr:     kafka.TCP(brokers...),
		Topic:    "availability-sync",
		Balancer: &kafka.Hash{},
	}

	return &kafkaPublisher{
		purchaseWriter: purchaseWriter,
		availWriter:    availWriter,
	}
}

func CreateTopics(brokers []string, topics ...string) error {
	var conn *kafka.Conn
	var err error

	for i := 0; i < 5; i++ {
		for _, broker := range brokers {
			conn, err = kafka.Dial("tcp", broker)
			if err == nil {
				break
			}
		}
		if err == nil {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		return err
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return err
	}
	controllerAddr := net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port))

	controllerConn, err := kafka.Dial("tcp", controllerAddr)
	if err != nil {
		return err
	}
	defer controllerConn.Close()

	topicConfigs := make([]kafka.TopicConfig, len(topics))
	for i, t := range topics {
		topicConfigs[i] = kafka.TopicConfig{
			Topic:             t,
			NumPartitions:     3,
			ReplicationFactor: 1,
		}
	}

	err = controllerConn.CreateTopics(topicConfigs...)
	if err != nil {
		return err
	}

	return nil
}

func (p *kafkaPublisher) PublishPurchaseRequest(ctx context.Context, key string, payload []byte) error {
	return p.purchaseWriter.WriteMessages(ctx, kafka.Message{
		Key:   []byte(key),
		Value: payload,
	})
}

func (p *kafkaPublisher) PublishAvailabilityUpdate(ctx context.Context, key string, payload []byte) error {
	return p.availWriter.WriteMessages(ctx, kafka.Message{
		Key:   []byte(key),
		Value: payload,
	})
}

func (p *kafkaPublisher) Close() {
	_ = p.purchaseWriter.Close()
	_ = p.availWriter.Close()
}
