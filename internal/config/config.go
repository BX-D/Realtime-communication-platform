package config

import (
	"log"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

// Config holds runtime configuration for the platform.
type Config struct {
	Environment      string
	HTTPPort         string
	DatabaseURL      string
	RedisAddr        string
	RedisPassword    string
	KafkaBrokers     []string
	KafkaTopic       string
	MetricsAddr      string
	WebRTCSTUNServer string
}

// Load reads configuration from environment variables with sensible defaults.
func Load() Config {
	_ = godotenv.Load()

	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		brokers = "localhost:9092"
	}

	return Config{
		Environment:      getEnv("APP_ENV", "development"),
		HTTPPort:         getEnv("HTTP_PORT", "8080"),
		DatabaseURL:      getEnv("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/rtc?sslmode=disable"),
		RedisAddr:        getEnv("REDIS_ADDR", "localhost:6379"),
		RedisPassword:    os.Getenv("REDIS_PASSWORD"),
		KafkaBrokers:     splitAndTrim(brokers),
		KafkaTopic:       getEnv("KAFKA_TOPIC", "rtc-messages"),
		MetricsAddr:      getEnv("METRICS_ADDR", ":9090"),
		WebRTCSTUNServer: getEnv("WEBRTC_STUN_SERVER", "stun:stun.l.google.com:19302"),
	}
}

func getEnv(key, fallback string) string {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	return value
}

func splitAndTrim(value string) []string {
	var out []string
	for _, part := range strings.Split(value, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		out = []string{"localhost:9092"}
	}
	return out
}

// ParseIntEnv reads an int env var with fallback.
func ParseIntEnv(key string, fallback int) int {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		log.Printf("invalid int env %s=%s, using fallback %d", key, value, fallback)
		return fallback
	}
	return parsed
}
