package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Event struct {
	EventID       string `json:"event_id"`
	OrderID       string `json:"order_id"`
	Status        string `json:"status"`
	SchemaVersion int    `json:"schema_version"`
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
func apply(ctx context.Context, db *sql.DB, e Event) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, "INSERT INTO processed_events(event_id) VALUES ($1) ON CONFLICT DO NOTHING", e.EventID)
	if err != nil {
		return err
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if inserted == 1 {
		if _, err = tx.ExecContext(ctx, "INSERT INTO order_results VALUES ($1,$2,1) ON CONFLICT(order_id) DO UPDATE SET status=EXCLUDED.status,applied_count=order_results.applied_count+1", e.OrderID, e.Status); err != nil {
			return err
		}
	}
	return tx.Commit()
}
func run() error {
	if len(os.Args) != 3 {
		return errors.New("seed|consume|dlt count")
	}
	command := os.Args[1]
	count, err := strconv.Atoi(os.Args[2])
	if err != nil {
		return err
	}
	topic := env("KAFKA_TOPIC", "errors-orders")
	group := env("KAFKA_GROUP", "errors-reader")
	opts := []kgo.Opt{kgo.SeedBrokers(env("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")), kgo.RecordPartitioner(kgo.ManualPartitioner())}
	if command == "consume" {
		opts = append(opts, kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll())
	}
	if command == "dlt" {
		opts = append(opts, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic + "-dlt": {0: kgo.NewOffset().AtStart()}}))
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer func() { client.AllowRebalance(); client.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if command == "seed" {
		for _, e := range []Event{{"temporary-1", "order-101", "created", 1}, {"bad-1", "order-101", "unknown", 1}, {"paid-1", "order-101", "paid", 1}} {
			payload, _ := json.Marshal(e)
			if err := client.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: 0, Key: []byte(e.OrderID), Value: payload}).FirstErr(); err != nil {
				return err
			}
		}
		fmt.Println("seeded 3")
		return nil
	}
	db, err := sql.Open("pgx", env("DATABASE_URL", "postgresql://lesson:lesson@localhost:25432/orders"))
	if err != nil {
		return err
	}
	defer db.Close()
	for i := 0; i < count; i++ {
		fetches := client.PollRecords(ctx, 1)
		if err := fetches.Err(); err != nil {
			return err
		}
		records := fetches.Records()
		if len(records) != 1 {
			return errors.New("read deadline exceeded")
		}
		r := records[0]
		if command == "dlt" {
			fmt.Println(string(r.Value))
			continue
		}
		var e Event
		decodeErr := json.Unmarshal(r.Value, &e)
		var problem error
		for attempt := 1; attempt <= 3; attempt++ {
			problem = decodeErr
			if problem == nil && (e.EventID == "" || e.OrderID == "" || e.SchemaVersion != 1 || (e.Status != "created" && e.Status != "paid")) {
				problem = errors.New("invalid event")
			}
			if problem != nil {
				break
			}
			// Управляемый временный отказ только для первого события
			if e.EventID == "temporary-1" && attempt < 3 {
				problem = errors.New("temporary database failure")
			} else {
				problem = apply(ctx, db, e)
			}
			fmt.Printf("attempt %s %d\n", e.EventID, attempt)
			if problem == nil {
				break
			}
			if attempt < 3 {
				time.Sleep(time.Duration(attempt) * 100 * time.Millisecond)
			}
		}
		if problem != nil {
			envelope, _ := json.Marshal(map[string]any{"event_id": e.EventID, "source_topic": r.Topic, "source_partition": r.Partition, "source_offset": r.Offset, "reason": problem.Error(), "payload": string(r.Value)})
			if err := client.ProduceSync(ctx, &kgo.Record{Topic: topic + "-dlt", Partition: 0, Key: r.Key, Value: envelope}).FirstErr(); err != nil {
				return err
			}
			fmt.Printf("dead-letter %s offset=%d\n", e.EventID, r.Offset)
		} else {
			fmt.Printf("processed %s offset=%d\n", e.EventID, r.Offset)
		}
		// Если DLT не подтвердил публикацию, позиция источника не сохраняется
		if err := client.CommitRecords(ctx, r); err != nil {
			return err
		}
		client.AllowRebalance()
	}
	return nil
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
