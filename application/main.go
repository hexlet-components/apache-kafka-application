package main

import (
	"context"
	"crypto/rand"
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
	CorrelationID string `json:"correlation_id,omitempty"`
	CausationID   string `json:"causation_id,omitempty"`
}

func newEvent(id, order, status string) Event {
	event := Event{EventID: id, OrderID: order, Status: status, SchemaVersion: 1}
	if os.Getenv("KAFKA_TRACE") == "1" {
		event.CorrelationID = env("CORRELATION_ID", "operation-"+order)
		event.CausationID = env("CAUSATION_ID", "command-"+id)
	}
	return event
}

func trace(role string, event Event, outcome string, started time.Time) {
	if os.Getenv("KAFKA_TRACE") != "1" {
		return
	}
	id := make([]byte, 16)
	if _, err := rand.Read(id); err != nil {
		panic(err)
	}
	entry := map[string]any{"role": role, "event_id": event.EventID, "correlation_id": event.CorrelationID, "causation_id": event.CausationID, "attempt_id": fmt.Sprintf("%x", id), "outcome": outcome, "duration_ms": time.Since(started).Milliseconds()}
	payload, err := json.Marshal(entry)
	if err != nil {
		panic(err)
	}
	fmt.Fprintln(os.Stderr, string(payload))
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func publish(ctx context.Context, client *kgo.Client, topic, payload string) error {
	started := time.Now()
	var event Event
	if err := json.Unmarshal([]byte(payload), &event); err != nil {
		return err
	}
	record := &kgo.Record{Topic: topic, Partition: 0, Key: []byte(event.OrderID), Value: []byte(payload)}
	if err := client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return err
	}
	fmt.Println("published", event.EventID)
	role := "producer"
	if os.Args[1] == "relay" {
		role = "relay"
	}
	trace(role, event, "published", started)
	return nil
}

func apply(ctx context.Context, db *sql.DB, event Event, mode string) (bool, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, "INSERT INTO processed_events(event_id) VALUES ($1) ON CONFLICT DO NOTHING", event.EventID)
	if err != nil {
		return false, err
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if mode == "fail" {
		return false, errors.New("processing failed; transaction rolled back")
	}
	if inserted == 1 {
		_, err = tx.ExecContext(ctx, "INSERT INTO order_results VALUES ($1,$2,1) ON CONFLICT (order_id) DO UPDATE SET status=EXCLUDED.status, applied_count=order_results.applied_count+1", event.OrderID, event.Status)
		if err != nil {
			return false, err
		}
	}
	return inserted == 1, tx.Commit()
}

func run() error {
	if len(os.Args) < 2 {
		return errors.New("use send, read, consume, order or relay")
	}
	command := os.Args[1]
	args := os.Args[2:]
	topic := env("KAFKA_TOPIC", "application-orders")
	group := env("KAFKA_GROUP", "application-reader")
	opts := []kgo.Opt{kgo.SeedBrokers(env("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.RequiredAcks(kgo.AllISRAcks())}
	if command == "consume" {
		opts = append(opts, kgo.ConsumerGroup(group), kgo.SessionTimeout(6*time.Second), kgo.HeartbeatInterval(2*time.Second), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll())
	} else if command == "read" {
		opts = append(opts, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}))
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer func() {
		client.AllowRebalance()
		client.Close()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	if command == "send" {
		if len(args) != 3 {
			return errors.New("send event_id order_id status")
		}
		payload, err := json.Marshal(newEvent(args[0], args[1], args[2]))
		if err != nil {
			return err
		}
		return publish(ctx, client, topic, string(payload))
	}
	if command == "read" {
		count, err := strconv.Atoi(args[0])
		if err != nil {
			return err
		}
		for i := 0; i < count; i++ {
			fetches := client.PollRecords(ctx, 1)
			if errs := fetches.Errors(); len(errs) > 0 {
				return errs[0].Err
			}
			records := fetches.Records()
			if len(records) != 1 {
				return errors.New("read deadline exceeded")
			}
			fmt.Println(string(records[0].Value))
		}
		return nil
	}
	db, err := sql.Open("pgx", env("DATABASE_URL", "postgresql://lesson:lesson@localhost:25432/orders"))
	if err != nil {
		return err
	}
	defer db.Close()
	switch command {
	case "consume":
		count, err := strconv.Atoi(args[0])
		if err != nil {
			return err
		}
		mode := "ok"
		if len(args) > 1 {
			mode = args[1]
		}
		for i := 0; i < count; i++ {
			fetches := client.PollRecords(ctx, 1)
			if errs := fetches.Errors(); len(errs) > 0 {
				return errs[0].Err
			}
			records := fetches.Records()
			if len(records) != 1 {
				return errors.New("consume deadline exceeded")
			}
			record := records[0]
			var event Event
			if err = json.Unmarshal(record.Value, &event); err != nil {
				return err
			}
			if event.SchemaVersion != 1 {
				return errors.New("unsupported schema_version")
			}
			started := time.Now()
			applied, err := apply(ctx, db, event, mode)
			if err != nil {
				trace("consumer", event, "failed", started)
				return err
			}
			result := "duplicate"
			if applied {
				result = "applied"
			}
			fmt.Printf("%s %s offset=%d\n", result, event.EventID, record.Offset)
			trace("consumer", event, result, started)
			// Аварийный выход пропускает defer и commit Kafka
			if mode == "crash" {
				os.Exit(23)
			}
			// CommitRecords сохраняет offset записи + 1
			if err = client.CommitRecords(ctx, record); err != nil {
				return err
			}
			client.AllowRebalance()
		}
	case "order":
		if len(args) != 3 {
			return errors.New("order event_id order_id status")
		}
		started := time.Now()
		event := newEvent(args[0], args[1], args[2])
		payload, err := json.Marshal(event)
		if err != nil {
			return err
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err = tx.ExecContext(ctx, "INSERT INTO orders VALUES ($1,$2) ON CONFLICT (order_id) DO UPDATE SET status=EXCLUDED.status", event.OrderID, event.Status); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO outbox(event_id,order_id,payload) VALUES ($1,$2,$3)", event.EventID, event.OrderID, string(payload)); err != nil {
			return err
		}
		if err = tx.Commit(); err != nil {
			return err
		}
		fmt.Println("saved", event.EventID)
		trace("orders", event, "saved", started)
	case "relay":
		rows, err := db.QueryContext(ctx, "SELECT event_id,payload FROM outbox WHERE NOT published ORDER BY sequence")
		if err != nil {
			return err
		}
		type pending struct{ id, payload string }
		messages := []pending{}
		for rows.Next() {
			var m pending
			if err = rows.Scan(&m.id, &m.payload); err != nil {
				rows.Close()
				return err
			}
			messages = append(messages, m)
		}
		rows.Close()
		if err = rows.Err(); err != nil {
			return err
		}
		for _, m := range messages {
			if err = publish(ctx, client, topic, m.payload); err != nil {
				return err
			}
			if len(args) > 0 && args[0] == "crash" {
				os.Exit(24)
			}
			if _, err = db.ExecContext(ctx, "UPDATE outbox SET published=true WHERE event_id=$1", m.id); err != nil {
				return err
			}
		}
		fmt.Println("relayed", len(messages))
	default:
		return errors.New("unknown command")
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
