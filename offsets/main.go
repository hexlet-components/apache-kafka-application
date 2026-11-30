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
		return errors.New("use seed, ok, fail, before, after or unsafe")
	}
	mode := os.Args[1]
	topic := env("KAFKA_TOPIC", "offsets-lab")
	group := env("KAFKA_GROUP", "offsets-reader")
	opts := []kgo.Opt{kgo.SeedBrokers(env("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")), kgo.RecordPartitioner(kgo.ManualPartitioner())}
	if mode != "seed" {
		opts = append(opts, kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.SessionTimeout(6*time.Second), kgo.HeartbeatInterval(time.Second))
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	if mode == "seed" {
		for _, value := range []string{"event-1", "event-2"} {
			if err := client.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: 0, Value: []byte(value)}).FirstErr(); err != nil {
				return err
			}
		}
		fmt.Println("seeded 2")
		return nil
	}
	for {
		fetches := client.PollRecords(ctx, 1)
		if errs := fetches.Errors(); len(errs) != 0 {
			return errs[0].Err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		for _, record := range fetches.Records() {
			fmt.Printf("received %d %s\n", record.Offset, record.Value)
			if mode == "fail" {
				return errors.New("processing failed; stop without commit")
			}
			if mode == "unsafe" && record.Offset == 0 {
				fmt.Println("processing failed; INCORRECTLY continuing")
				client.AllowRebalance()
				continue
			}
			fmt.Printf("processed %d\n", record.Offset)
			if mode == "before" {
				os.Exit(86)
			}
			if err := client.CommitRecords(ctx, record); err != nil {
				return err
			}
			fmt.Printf("committed %d\n", record.Offset+1)
			if mode == "after" {
				os.Exit(86)
			}
			return nil
		}
		client.AllowRebalance()
	}
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
