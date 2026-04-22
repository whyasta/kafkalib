package kafka

import (
	"context"
	"log"

	"github.com/whyasta/kafkalib/config"

	"github.com/segmentio/kafka-go"
)

// Producer wraps a kafka.Writer for publishing messages.
type Producer struct {
	writer *kafka.Writer
	config *config.Config
}

// NewProducer creates a Producer configured from the given config.
// The default topic is cfg.Kafka.Topic, but can be overridden per message.
func NewProducer(cfg *config.Config) (*Producer, error) {
	transport := CreateTransport(cfg)

	writer := &kafka.Writer{
		Addr:                   kafka.TCP(cfg.Kafka.Brokers...),
		Topic:                  "",
		AllowAutoTopicCreation: cfg.Kafka.AutoCreateTopics,
		BatchTimeout:           cfg.Kafka.BatchTimeout,
		BatchSize:              cfg.Kafka.BatchSize,
		RequiredAcks:           kafka.RequiredAcks(cfg.Kafka.RequiredAcks),
		Async:                  true,
		ErrorLogger:            kafka.LoggerFunc(log.Printf),
		Transport:              transport,
	}

	return &Producer{
		writer: writer,
		config: cfg,
	}, nil
}

// Send publishes a message to the specified topic.
// If topic is empty, cfg.Kafka.Topic is used.
func (p *Producer) Send(topic string, key, value []byte, headers map[string]string) error {
	if topic == "" {
		topic = p.config.Kafka.Topic
	}

	var kafkaHeaders []kafka.Header
	for k, v := range headers {
		kafkaHeaders = append(kafkaHeaders, kafka.Header{Key: k, Value: []byte(v)})
	}

	msg := kafka.Message{
		Topic:   topic,
		Key:     key,
		Value:   value,
		Headers: kafkaHeaders,
	}

	ctx, cancel := context.WithTimeout(context.Background(), p.config.Kafka.ProducerTimeout)
	defer cancel()

	return p.writer.WriteMessages(ctx, msg)
}

// SendMessage is a convenience for sending a simple key-value message.
func (p *Producer) SendMessage(topic string, key, value []byte) error {
	return p.Send(topic, key, value, nil)
}

// Close flushes and closes the producer.
func (p *Producer) Close() error {
	return p.writer.Close()
}

// Writer returns the underlying kafka.Writer for advanced use cases.
func (p *Producer) Writer() *kafka.Writer {
	return p.writer
}
