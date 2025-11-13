package messaging

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/example/rtc-platform/internal/models"
	"github.com/segmentio/kafka-go"
)

// Stream wraps Kafka writers/readers for async messaging.
type Stream struct {
	writer *kafka.Writer
	reader *kafka.Reader
}

// NewStream configures producer/consumer with sensible batching settings.
func NewStream(brokers []string, topic string, consumerGroup string) *Stream {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		BatchSize:    1024,
		BatchBytes:   4 << 20,
		RequiredAcks: kafka.RequireAll,
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    topic,
		GroupID:  consumerGroup,
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})

	return &Stream{writer: writer, reader: reader}
}

// PublishMessage serializes and writes message payloads to Kafka.
func (s *Stream) PublishMessage(ctx context.Context, payload *models.Message) error {
	bytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	return s.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(payload.GroupID),
		Value: bytes,
		Time:  time.Now().UTC(),
	})
}

// Consume starts a goroutine that processes Kafka messages.
func (s *Stream) Consume(ctx context.Context, handler func(context.Context, kafka.Message) error) {
	go func() {
		for {
			m, err := s.reader.FetchMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("kafka fetch error: %v", err)
				continue
			}

			if err := handler(ctx, m); err != nil {
				log.Printf("kafka handler error: %v", err)
				continue
			}

			if err := s.reader.CommitMessages(ctx, m); err != nil {
				log.Printf("kafka commit error: %v", err)
			}
		}
	}()
}

// Close releases Kafka resources.
func (s *Stream) Close() error {
	if err := s.writer.Close(); err != nil {
		return err
	}
	return s.reader.Close()
}
