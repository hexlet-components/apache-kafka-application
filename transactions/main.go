package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func run() error {
	if len(os.Args) != 2 {
		return errors.New("use seed, abort, commit or read")
	}
	mode := os.Args[1]
	input := env("TX_INPUT", "transaction-input")
	output := env("TX_OUTPUT", "transaction-output")
	group := env("KAFKA_GROUP", "transaction-reader")
	broker := env("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	if mode == "seed" || mode == "read" {
		opts := []kgo.Opt{kgo.SeedBrokers(broker), kgo.RecordPartitioner(kgo.ManualPartitioner())}
		if mode == "read" {
			opts = append(opts, kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{output: {0: kgo.NewOffset().AtStart()}}))
		}
		client, err := kgo.NewClient(opts...)
		if err != nil {
			return err
		}
		defer client.Close()
		if mode == "seed" {
			if err := client.ProduceSync(ctx, &kgo.Record{Topic: input, Partition: 0, Key: []byte("order-201"), Value: []byte("paid")}).FirstErr(); err != nil {
				return err
			}
			fmt.Println("seeded 1")
			return nil
		}
		readCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		count := 0
		for readCtx.Err() == nil {
			fetches := client.PollRecords(readCtx, 10)
			if errs := fetches.Errors(); len(errs) != 0 && readCtx.Err() == nil {
				return errs[0].Err
			}
			for _, record := range fetches.Records() {
				fmt.Printf("visible %s %s\n", record.Key, record.Value)
				count++
			}
		}
		fmt.Printf("visible_count %d\n", count)
		return nil
	}
	if mode != "abort" && mode != "commit" {
		return errors.New("unknown transaction mode")
	}
	session, err := kgo.NewGroupTransactSession(
		kgo.SeedBrokers(broker), kgo.ConsumerGroup(group), kgo.ConsumeTopics(input),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(),
		kgo.TransactionalID(env("TRANSACTIONAL_ID", "transform-"+group)),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)
	if err != nil {
		return err
	}
	defer session.Close()
	var record *kgo.Record
	for record == nil {
		fetches := session.PollRecords(ctx, 1)
		if errs := fetches.Errors(); len(errs) != 0 {
			return errs[0].Err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if records := fetches.Records(); len(records) != 0 {
			record = records[0]
		}
	}
	fmt.Printf("input_offset %d\n", record.Offset)
	if err := session.Begin(); err != nil {
		return err
	}
	if err := session.ProduceSync(ctx, &kgo.Record{Topic: output, Partition: 0, Key: record.Key, Value: []byte("ready")}).FirstErr(); err != nil {
		_, _ = session.End(context.Background(), kgo.TryAbort)
		return err
	}
	end := kgo.TryAbort
	if mode == "commit" {
		end = kgo.TryCommit
	}
	// End сохраняет полученные входные позиции в той же транзакции, что и выход
	committed, err := session.End(context.Background(), end)
	if err != nil {
		return err
	}
	if mode == "commit" && !committed {
		return errors.New("transaction aborted during rebalance")
	}
	if committed {
		fmt.Printf("committed next_offset %d\n", record.Offset+1)
	} else {
		fmt.Println("aborted; input position unchanged")
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
