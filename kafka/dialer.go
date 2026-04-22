package kafka

import (
	"crypto/tls"
	"log"

	"github.com/whyasta/kafkalib/config"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/plain"
	"github.com/segmentio/kafka-go/sasl/scram"
)

// CreateDialer creates a kafka.Dialer with SASL and TLS from config.
func CreateDialer(cfg *config.Config) (*kafka.Dialer, error) {
	dialer := &kafka.Dialer{
		Timeout:   cfg.Kafka.ProducerTimeout,
		DualStack: true,
	}

	if cfg.Kafka.EnableTLS {
		dialer.TLS = &tls.Config{
			InsecureSkipVerify: cfg.Kafka.TLSSkipVerify,
		}
	}

	if cfg.IsAuthEnabled() {
		mechanism, err := createSASLMechanism(cfg.Kafka.SASLMechanism, cfg.Kafka.Username, cfg.Kafka.Password)
		if err != nil {
			return nil, err
		}
		dialer.SASLMechanism = mechanism
	}

	return dialer, nil
}

// CreateTransport creates a kafka.Transport with SASL and TLS from config.
func CreateTransport(cfg *config.Config) *kafka.Transport {
	transport := &kafka.Transport{}

	if cfg.IsAuthEnabled() {
		mechanism, err := createSASLMechanism(cfg.Kafka.SASLMechanism, cfg.Kafka.Username, cfg.Kafka.Password)
		if err != nil {
			log.Printf("Failed to create SASL mechanism: %v", err)
			return transport
		}
		transport.SASL = mechanism
		log.Printf("SASL authentication configured: %s", cfg.Kafka.SASLMechanism)
	}

	if cfg.Kafka.EnableTLS {
		transport.TLS = &tls.Config{
			InsecureSkipVerify: cfg.Kafka.TLSSkipVerify,
		}
	}

	return transport
}

func createSASLMechanism(mechanism, username, password string) (sasl.Mechanism, error) {
	switch mechanism {
	case "SCRAM-SHA-256":
		return scram.Mechanism(scram.SHA256, username, password)
	case "SCRAM-SHA-512":
		return scram.Mechanism(scram.SHA512, username, password)
	default:
		// PLAIN or unknown → fallback to PLAIN
		if mechanism != "" && mechanism != "PLAIN" {
			log.Printf("Warning: Unsupported SASL mechanism '%s', using PLAIN", mechanism)
		}
		return plain.Mechanism{Username: username, Password: password}, nil
	}
}
