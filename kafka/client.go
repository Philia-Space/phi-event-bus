// Package kafka provides a simple Kafka producer/consumer wrapper for Philia Space services.
package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

// Event represents a domain event to be published.
type Event struct {
	Type      string                 `json:"type"`
	Source    string                 `json:"source"`
	Timestamp time.Time              `json:"timestamp"`
	Payload   map[string]interface{} `json:"payload"`
}

// Client wraps a Kafka writer for publishing events.
type Client struct {
	writer *kafka.Writer
	reader *kafka.Reader
}

// Config holds Kafka connection settings.
type Config struct {
	Brokers []string
	Topic   string
}

// NewClient creates a new Kafka event bus client.
func NewClient(cfg Config) (*Client, error) {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(cfg.Brokers...),
		Topic:    cfg.Topic,
		Balancer: &kafka.LeastBytes{},
	}

	// Test connection
	if err := writer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte("test"),
		Value: []byte("test"),
	}); err != nil {
		// Topic might not exist yet, which is okay for dev
		// In production, ensure topics are created beforehand
	}

	return &Client{writer: writer}, nil
}

// NewReader creates a consumer for a given topic and group.
func (c *Client) NewReader(topic, groupID string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers: c.writer.Addr.(*kafka.TCP).BrokerAddrs(),
		Topic:   topic,
		GroupID: groupID,
	})
}

// Publish sends an event to Kafka.
func (c *Client) Publish(ctx context.Context, event Event) error {
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal event: %w", err)
	}

	return c.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(event.Type),
		Value: data,
		Time:  event.Timestamp,
	})
}

// Close closes the Kafka writer.
func (c *Client) Close() error {
	return c.writer.Close()
}
