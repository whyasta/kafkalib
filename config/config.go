package config

import (
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/joho/godotenv"
	"github.com/spf13/viper"
)

type Config struct {
	Kafka KafkaConfig `mapstructure:"kafka"`
	App   AppConfig   `mapstructure:"app"`
}

type KafkaConfig struct {
	Brokers        []string      `mapstructure:"brokers"`
	ConsumerGroup  string        `mapstructure:"consumer_group"`
	Topic          string        `mapstructure:"topic"`
	ProducerTimeout time.Duration `mapstructure:"producer_timeout"`
	ConsumerTimeout time.Duration `mapstructure:"consumer_timeout"`
	BatchSize      int           `mapstructure:"batch_size"`
	BatchTimeout   time.Duration `mapstructure:"batch_timeout"`
	MinBytes       int           `mapstructure:"min_bytes"`
	MaxBytes       int           `mapstructure:"max_bytes"`
	CommitInterval time.Duration `mapstructure:"commit_interval"`
	AutoCreateTopics bool        `mapstructure:"auto_create_topics"`
	RequiredAcks   int           `mapstructure:"required_acks"`
	RetryMax       int           `mapstructure:"retry_max"`
	StartOffset    string        `mapstructure:"start_offset"`

	// Authentication
	Username         string `mapstructure:"username"`
	Password         string `mapstructure:"password"`
	SASLMechanism    string `mapstructure:"sasl_mechanism"`
	SecurityProtocol string `mapstructure:"security_protocol"`

	// TLS/SSL
	EnableTLS     bool   `mapstructure:"enable_tls"`
	TLSSkipVerify bool   `mapstructure:"tls_skip_verify"`
	TLSCertFile   string `mapstructure:"tls_cert_file"`
	TLSKeyFile    string `mapstructure:"tls_key_file"`
	TLSCAFile     string `mapstructure:"tls_ca_file"`
}

type AppConfig struct {
	RequestTimeout     time.Duration `mapstructure:"request_timeout"`
	CleanupInterval    time.Duration `mapstructure:"cleanup_interval"`
	MaxPendingRequests int           `mapstructure:"max_pending_requests"`
	RequestExpiration  time.Duration `mapstructure:"request_expiration"`
	LogLevel           string        `mapstructure:"log_level"`
	GracefulShutdown   time.Duration `mapstructure:"graceful_shutdown"`
}

// IsAuthEnabled returns true if SASL credentials are configured.
func (c *Config) IsAuthEnabled() bool {
	return c.Kafka.Username != "" && c.Kafka.Password != ""
}

// IsTLSEnabled returns true if TLS is enabled.
func (c *Config) IsTLSEnabled() bool {
	return c.Kafka.EnableTLS
}

// DefaultConfig returns a Config with sensible defaults.
func DefaultConfig() *Config {
	return &Config{
		Kafka: KafkaConfig{
			Brokers:          []string{"localhost:9092"},
			ConsumerGroup:    "default-group",
			Topic:            "default-topic",
			ProducerTimeout:  10 * time.Second,
			ConsumerTimeout:  500 * time.Millisecond,
			BatchSize:        100,
			BatchTimeout:     10 * time.Millisecond,
			MinBytes:         10240,
			MaxBytes:         10485760,
			CommitInterval:   time.Second,
			AutoCreateTopics: true,
			RequiredAcks:     -1,
			RetryMax:         3,
			StartOffset:      "latest",
			SASLMechanism:    "PLAIN",
			SecurityProtocol: "PLAINTEXT",
		},
		App: AppConfig{
			RequestTimeout:     30 * time.Second,
			CleanupInterval:    30 * time.Second,
			MaxPendingRequests: 10000,
			RequestExpiration:  5 * time.Minute,
			LogLevel:           "info",
			GracefulShutdown:   30 * time.Second,
		},
	}
}

// LoadFromEnv loads configuration from environment variables and optional .env file.
// It merges with DefaultConfig, so any unset value falls back to defaults.
func LoadFromEnv(envFiles ...string) (*Config, error) {
	// Load .env file(s)
	for _, f := range envFiles {
		if err := godotenv.Load(f); err != nil {
			if !os.IsNotExist(err) {
				log.Printf("Error loading env file %s: %v", f, err)
			}
		}
	}
	// If no files specified, try default .env
	if len(envFiles) == 0 {
		if err := godotenv.Load(".env"); err != nil && !os.IsNotExist(err) {
			log.Printf("Error loading .env file: %v", err)
		}
	}

	setDefaults()

	viper.AutomaticEnv()
	viper.SetEnvKeyReplacer(strings.NewReplacer(".", "_", "-", "_"))
	bindEnvironmentVariables()

	cfg := &Config{}
	if err := viper.Unmarshal(cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %v", err)
	}

	// Parse brokers from comma-separated string
	if brokersStr := viper.GetString("kafka.brokers"); brokersStr != "" {
		cfg.Kafka.Brokers = strings.Split(brokersStr, ",")
		for i, b := range cfg.Kafka.Brokers {
			cfg.Kafka.Brokers[i] = strings.TrimSpace(b)
		}
	}

	if err := validateKafkaConfig(cfg); err != nil {
		return nil, err
	}

	return cfg, nil
}

func bindEnvironmentVariables() {
	// Kafka bindings
	viper.BindEnv("kafka.brokers", "KAFKA_BROKERS")
	viper.BindEnv("kafka.topic", "KAFKA_TOPIC")
	viper.BindEnv("kafka.consumer_group", "KAFKA_CONSUMER_GROUP")
	viper.BindEnv("kafka.producer_timeout", "KAFKA_PRODUCER_TIMEOUT")
	viper.BindEnv("kafka.consumer_timeout", "KAFKA_CONSUMER_TIMEOUT")
	viper.BindEnv("kafka.batch_size", "KAFKA_BATCH_SIZE")
	viper.BindEnv("kafka.batch_timeout", "KAFKA_BATCH_TIMEOUT")
	viper.BindEnv("kafka.min_bytes", "KAFKA_MIN_BYTES")
	viper.BindEnv("kafka.max_bytes", "KAFKA_MAX_BYTES")
	viper.BindEnv("kafka.commit_interval", "KAFKA_COMMIT_INTERVAL")
	viper.BindEnv("kafka.auto_create_topics", "KAFKA_AUTO_CREATE_TOPICS")
	viper.BindEnv("kafka.required_acks", "KAFKA_REQUIRED_ACKS")
	viper.BindEnv("kafka.retry_max", "KAFKA_RETRY_MAX")
	viper.BindEnv("kafka.start_offset", "KAFKA_START_OFFSET")

	// Authentication
	viper.BindEnv("kafka.username", "KAFKA_USERNAME")
	viper.BindEnv("kafka.password", "KAFKA_PASSWORD")
	viper.BindEnv("kafka.sasl_mechanism", "KAFKA_SASL_MECHANISM")
	viper.BindEnv("kafka.security_protocol", "KAFKA_SECURITY_PROTOCOL")

	// TLS
	viper.BindEnv("kafka.enable_tls", "KAFKA_ENABLE_TLS")
	viper.BindEnv("kafka.tls_skip_verify", "KAFKA_TLS_SKIP_VERIFY")
	viper.BindEnv("kafka.tls_cert_file", "KAFKA_TLS_CERT_FILE")
	viper.BindEnv("kafka.tls_key_file", "KAFKA_TLS_KEY_FILE")
	viper.BindEnv("kafka.tls_ca_file", "KAFKA_TLS_CA_FILE")

	// App
	viper.BindEnv("app.request_timeout", "APP_REQUEST_TIMEOUT")
	viper.BindEnv("app.cleanup_interval", "APP_CLEANUP_INTERVAL")
	viper.BindEnv("app.max_pending_requests", "APP_MAX_PENDING_REQUESTS")
	viper.BindEnv("app.request_expiration", "APP_REQUEST_EXPIRATION")
	viper.BindEnv("app.log_level", "APP_LOG_LEVEL")
	viper.BindEnv("app.graceful_shutdown", "APP_GRACEFUL_SHUTDOWN")
}

func setDefaults() {
	viper.SetDefault("kafka.brokers", []string{"localhost:9092"})
	viper.SetDefault("kafka.topic", "default-topic")
	viper.SetDefault("kafka.consumer_group", "default-group")
	viper.SetDefault("kafka.producer_timeout", "10s")
	viper.SetDefault("kafka.consumer_timeout", "500ms")
	viper.SetDefault("kafka.batch_size", 100)
	viper.SetDefault("kafka.batch_timeout", "10ms")
	viper.SetDefault("kafka.min_bytes", 10240)
	viper.SetDefault("kafka.max_bytes", 10485760)
	viper.SetDefault("kafka.commit_interval", "1s")
	viper.SetDefault("kafka.auto_create_topics", true)
	viper.SetDefault("kafka.required_acks", -1)
	viper.SetDefault("kafka.retry_max", 3)
	viper.SetDefault("kafka.start_offset", "latest")
	viper.SetDefault("kafka.sasl_mechanism", "PLAIN")
	viper.SetDefault("kafka.security_protocol", "PLAINTEXT")
	viper.SetDefault("kafka.enable_tls", false)
	viper.SetDefault("kafka.tls_skip_verify", false)

	viper.SetDefault("app.request_timeout", "30s")
	viper.SetDefault("app.cleanup_interval", "30s")
	viper.SetDefault("app.max_pending_requests", 10000)
	viper.SetDefault("app.request_expiration", "5m")
	viper.SetDefault("app.log_level", "info")
	viper.SetDefault("app.graceful_shutdown", "30s")
}

func validateKafkaConfig(cfg *Config) error {
	if cfg.Kafka.Username != "" && cfg.Kafka.Password == "" {
		log.Println("Warning: Kafka username provided but password is empty")
	}

	validMechanisms := map[string]bool{"": true, "PLAIN": true, "SCRAM-SHA-256": true, "SCRAM-SHA-512": true}
	if !validMechanisms[cfg.Kafka.SASLMechanism] {
		log.Printf("Warning: Invalid SASL mechanism '%s', falling back to PLAIN", cfg.Kafka.SASLMechanism)
		cfg.Kafka.SASLMechanism = "PLAIN"
	}

	return nil
}
