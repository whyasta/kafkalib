// Package kafkalib provides a reusable Kafka consumer and producer library
// with built-in SASL authentication, TLS, and environment-based configuration.
//
// Quick start:
//
//	cfg, _ := config.LoadFromEnv()
//	consumer, _ := kafka.NewConsumer(cfg, "my-topic")
//	defer consumer.Close()
//
//	consumer.Subscribe(func(ctx context.Context, msg kafka.Message) error {
//	    fmt.Printf("Received: %s\n", string(msg.Value))
//	    return nil
//	})
package kafkalib
