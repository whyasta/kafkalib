package kafka

import (
	"context"
	"log"
	"time"

	"github.com/whyasta/kafkalib/config"

	"github.com/segmentio/kafka-go"
)

// MessageHandler is called for each consumed message.
type MessageHandler func(ctx context.Context, msg Message) error

// Message represents a consumed Kafka message.
type Message struct {
	Key       []byte
	Value     []byte
	Headers   map[string]string
	Topic     string
	Partition int
	Offset    int64
	Time      time.Time
}

// Consumer wraps a kafka.Reader for consuming messages from a topic.
type Consumer struct {
	reader *kafka.Reader
	config *config.Config
	ctx    context.Context
	cancel context.CancelFunc
}

// NewConsumer creates a Consumer for the given topic (or cfg.Kafka.Topic if empty).
func NewConsumer(cfg *config.Config, topic string) (*Consumer, error) {
	if topic == "" {
		topic = cfg.Kafka.Topic
	}

	ctx, cancel := context.WithCancel(context.Background())

	startOffset := kafka.LastOffset
	if cfg.Kafka.StartOffset == "earliest" {
		startOffset = kafka.FirstOffset
	}

	dialer, err := CreateDialer(cfg)
	if err != nil {
		cancel()
		return nil, err
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:          cfg.Kafka.Brokers,
		GroupID:          cfg.Kafka.ConsumerGroup,
		Topic:            topic,
		MinBytes:         cfg.Kafka.MinBytes,
		MaxBytes:         cfg.Kafka.MaxBytes,
		CommitInterval:   cfg.Kafka.CommitInterval,
		StartOffset:      startOffset,
		ErrorLogger:      kafka.LoggerFunc(log.Printf),
		SessionTimeout:   10 * time.Second,
		RebalanceTimeout: 10 * time.Second,
		Dialer:           dialer,
	})

	return &Consumer{
		reader: reader,
		config: cfg,
		ctx:    ctx,
		cancel: cancel,
	}, nil
}

// Subscribe starts consuming and calls handler for each message.
// This blocks until the context is cancelled or Close is called.
func (c *Consumer) Subscribe(handler MessageHandler) {
	log.Printf("Consumer started: topic=%s group=%s",
		c.reader.Config().Topic, c.reader.Config().GroupID)

	for {
		select {
		case <-c.ctx.Done():
			log.Println("Consumer stopped")
			return
		default:
			msg, err := c.reader.ReadMessage(c.ctx)
			if err != nil {
				if err == context.Canceled {
					continue
				}
				log.Printf("Consumer read error: %v", err)
				continue
			}

			m := toMessage(msg)
			if err := handler(c.ctx, m); err != nil {
				log.Printf("Handler error: key=%s err=%v", string(m.Key), err)
			}
		}
	}
}

// SubscribeAsync starts Subscribe in a background goroutine.
func (c *Consumer) SubscribeAsync(handler MessageHandler) {
	go c.Subscribe(handler)
}

// Close stops the consumer and releases resources.
func (c *Consumer) Close() error {
	c.cancel()
	return c.reader.Close()
}

// Reader returns the underlying kafka.Reader for advanced use cases.
func (c *Consumer) Reader() *kafka.Reader {
	return c.reader
}

func toMessage(msg kafka.Message) Message {
	headers := make(map[string]string, len(msg.Headers))
	for _, h := range msg.Headers {
		headers[h.Key] = string(h.Value)
	}
	return Message{
		Key:       msg.Key,
		Value:     msg.Value,
		Headers:   headers,
		Topic:     msg.Topic,
		Partition: msg.Partition,
		Offset:    msg.Offset,
		Time:      msg.Time,
	}
}
