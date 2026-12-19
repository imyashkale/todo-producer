// Command todo-producer is a long-running Kafka producer meant to run as a
// Kubernetes Deployment inside the cluster.
//
// It publishes one dummy todo every PRODUCE_INTERVAL (30s by default), without
// stopping, as a JSON "todo.created" event on KAFKA_TOPIC. A consumer can read
// the events from the topic later. It stops cleanly on SIGTERM/SIGINT.
//
// Configuration (environment variables):
//
//	KAFKA_BROKERS     comma-separated seed brokers (default: my-cluster-kafka-bootstrap.kafka.svc:9092)
//	KAFKA_TOPIC       topic to publish to          (default: test)
//	PRODUCE_INTERVAL  time between two todos, as a Go duration (default: 30s)
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Todo is the event payload. It mirrors the Todo model of the todo service so
// consumers can decode events with the same struct.
type Todo struct {
	Name   string `json:"name"`
	Active bool   `json:"active"`
}

// getenv returns the value of the environment variable key, or def if it is unset or empty.
func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// dummyTodo builds the seq-th fake todo. The name carries the creation time so
// it stays unique across pod restarts (seq starts again at 1 after a restart).
// Odd-numbered todos are active and even-numbered ones are inactive, so
// consumers see both states.
func dummyTodo(seq int, now time.Time) Todo {
	return Todo{
		Name:   fmt.Sprintf("todo-%s-%d", now.UTC().Format("20060102T150405Z"), seq),
		Active: seq%2 == 1,
	}
}

// toRecord wraps a todo in a Kafka record. The todo name is the record key, so
// every event for the same todo goes to the same partition and stays in order.
// Headers let consumers route or filter events without decoding the value.
func toRecord(todo Todo) (*kgo.Record, error) {
	value, err := json.Marshal(todo)
	if err != nil {
		return nil, err
	}
	return &kgo.Record{
		Key:   []byte(todo.Name),
		Value: value,
		Headers: []kgo.RecordHeader{
			{Key: "event-type", Value: []byte("todo.created")},
			{Key: "content-type", Value: []byte("application/json")},
		},
	}, nil
}

// produce publishes one todo and waits for Kafka to acknowledge it. A failure
// is logged and skipped: the producer keeps running and sends the next todo on
// the next tick.
func produce(ctx context.Context, client *kgo.Client, todo Todo) {
	rec, err := toRecord(todo)
	if err != nil {
		log.Printf("FAILED encode %s: %v", todo.Name, err)
		return
	}
	if err := client.ProduceSync(ctx, rec).FirstErr(); err != nil {
		log.Printf("FAILED produce %s: %v", todo.Name, err)
		return
	}
	// On success the client fills in the topic, partition and offset on the record.
	log.Printf("produced %s active=%t topic=%s partition=%d offset=%d",
		todo.Name, todo.Active, rec.Topic, rec.Partition, rec.Offset)
}

func main() {
	// Read configuration. The defaults point at the in-cluster Strimzi bootstrap service.
	brokers := strings.Split(getenv("KAFKA_BROKERS", "my-cluster-kafka-bootstrap.kafka.svc:9092"), ",")
	topic := getenv("KAFKA_TOPIC", "test")
	interval, err := time.ParseDuration(getenv("PRODUCE_INTERVAL", "30s"))
	if err != nil || interval <= 0 {
		log.Fatalf("invalid PRODUCE_INTERVAL %q", os.Getenv("PRODUCE_INTERVAL"))
	}

	// ctx is cancelled when Kubernetes stops the pod (SIGTERM) or on Ctrl+C,
	// which ends the produce loop below.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// franz-go producers are idempotent by default, so a retry after a network
	// error never duplicates a record. Idempotence requires acks=all.
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(interval), // give up on a todo before the next one is due
	)
	if err != nil {
		log.Fatalf("kafka client: %v", err)
	}
	defer client.Close() // close broker connections on exit

	log.Printf("producing 1 dummy todo every %s to topic %q via %v", interval, topic, brokers)

	// Send the first todo right away, then one on every tick until shutdown.
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for seq := 1; ; seq++ {
		produce(ctx, client, dummyTodo(seq, time.Now()))

		select {
		case <-ctx.Done():
			log.Printf("shutting down after %d todos", seq)
			return
		case <-ticker.C:
		}
	}
}
