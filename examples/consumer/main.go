package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/whyasta/kafkalib/config"
	"github.com/whyasta/kafkalib/kafka"
)

func main() {
	cfg, err := config.LoadFromEnv()
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	topic := cfg.Kafka.Topic
	if len(os.Args) > 1 {
		topic = os.Args[1]
	}

	consumer, err := kafka.NewConsumer(cfg, topic)
	if err != nil {
		log.Fatalf("Failed to create consumer: %v", err)
	}
	defer consumer.Close()

	// Graceful shutdown on SIGINT/SIGTERM
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		log.Println("Shutting down...")
		consumer.Close()
	}()

	log.Printf("Consuming from topic: %s", topic)

	consumer.Subscribe(func(ctx context.Context, msg kafka.Message) error {
		fmt.Printf("--- Message ---\n")
		fmt.Printf("Topic:     %s\n", msg.Topic)
		fmt.Printf("Partition: %d\n", msg.Partition)
		fmt.Printf("Offset:    %d\n", msg.Offset)
		fmt.Printf("Key:       %s\n", string(msg.Key))
		fmt.Printf("Value:     %s\n", string(msg.Value))
		if len(msg.Headers) > 0 {
			fmt.Printf("Headers:   %v\n", msg.Headers)
		}
		fmt.Println()
		return nil
	})
}
