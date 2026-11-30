package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
)

func main() {
	if len(os.Args) != 2 || (os.Args[1] != "send" && os.Args[1] != "read") {
		panic("use send or read")
	}
	ca, err := os.ReadFile("secrets/ca.pem")
	if err != nil {
		panic(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		panic("invalid CA")
	}
	role := os.Getenv("KAFKA_USER")
	if role == "" {
		role = "publisher"
		if os.Args[1] == "read" {
			role = "reader"
		}
	}
	password := os.Getenv("KAFKA_PASSWORD")
	if password == "" {
		password = role + "-lab"
	}
	options := []kgo.Opt{
		kgo.SeedBrokers("localhost:19094"),
		kgo.DialTLSConfig(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}),
		kgo.SASL(plain.Auth{User: role, Pass: password}.AsMechanism()),
		kgo.DisableIdempotentWrite(),
		kgo.RecordDeliveryTimeout(10 * time.Second),
	}
	if os.Args[1] == "read" {
		options = append(options, kgo.ConsumerGroup("secure-reader"), kgo.ConsumeTopics("secure-orders"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit())
	}
	client, err := kgo.NewClient(options...)
	if err != nil {
		panic(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if os.Args[1] == "send" {
		record := &kgo.Record{Topic: "secure-orders", Key: []byte("order-101"), Value: []byte(`{"event_id":"secure-1","order_id":"order-101","status":"paid"}`)}
		if err := client.ProduceSync(ctx, record).FirstErr(); err != nil {
			panic(err)
		}
		fmt.Println("sent secure-1")
		return
	}
	for {
		fetches := client.PollRecords(ctx, 1)
		if err := fetches.Err(); err != nil {
			panic(err)
		}
		if fetches.NumRecords() > 0 {
			fmt.Println(string(fetches.Records()[0].Value))
			return
		}
	}
}
