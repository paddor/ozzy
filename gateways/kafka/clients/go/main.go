// Command clients produces checked records through the Kafka gateway with
// franz-go or Sarama, then reads every partition back from its start
// without a consumer group. Then two members of a consumer group read them
// in turn (groups.go). Last come transactions (transactions.go).
//
// Usage: clients franz|sarama BOOTSTRAP TOPIC COUNT CODECS
//
//	clients group-chaos BOOTSTRAP TOPIC COUNT move|restart (chaos.go)
//
// CODECS is a comma list (none, gzip, snappy, lz4, zstd); each codec
// produces COUNT records of its own numbers. A header names the client, so several runs
// share a topic: each checks only its own records.
package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Deadline for one whole run.
const deadline = 120 * time.Second

func main() {
	if len(os.Args) == 4 && os.Args[1] == "member" {
		if err := member(os.Args[2], os.Args[3]); err != nil {
			fmt.Fprintf(os.Stderr, "member: %v\n", err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) == 6 && os.Args[1] == "group-chaos" {
		count, err := strconv.Atoi(os.Args[4])
		if err == nil && os.Args[5] != "move" && os.Args[5] != "restart" {
			err = fmt.Errorf("mode %q is neither move nor restart", os.Args[5])
		}
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), deadline)
			defer cancel()
			err = groupChaos(ctx, os.Args[2], os.Args[3], count, os.Args[5] == "move")
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "group-chaos: %v\n", err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) != 6 {
		fmt.Fprintln(os.Stderr, "usage: clients franz|sarama BOOTSTRAP TOPIC COUNT CODECS")
		os.Exit(2)
	}
	client, bootstrap, topic := os.Args[1], os.Args[2], os.Args[3]
	count, err := strconv.Atoi(os.Args[4])
	if err != nil || count <= 0 {
		fmt.Fprintln(os.Stderr, "COUNT must be a positive number")
		os.Exit(2)
	}
	codecs := strings.Split(os.Args[5], ",")
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	total := count * len(codecs)
	switch client {
	case "franz":
		err = franz(ctx, bootstrap, topic, count, codecs)
		if err == nil {
			err = franzGroup(ctx, bootstrap, topic, total)
		}
		if err == nil {
			err = franzConfigs(ctx, bootstrap, topic)
		}
		if err == nil {
			err = franzCluster(ctx, bootstrap)
		}
		if err == nil {
			err = franzTopics(ctx, bootstrap)
		}
		if err == nil {
			err = franzTransactions(ctx, bootstrap, topic, total)
		}
	case "sarama":
		err = saramaRun(ctx, bootstrap, topic, count, codecs)
		if err == nil {
			err = saramaGroup(ctx, bootstrap, topic, total)
		}
		if err == nil {
			err = saramaTransactions(ctx, bootstrap, topic)
		}
	default:
		err = fmt.Errorf("unknown client %q", client)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", client, err)
		os.Exit(1)
	}
	fmt.Printf("ok %s produced=%d consumed=%d groups=ok transactions=ok\n", client, total, total)
}

// The key and value of record n. Every fifth record has no key.
func record(n int) ([]byte, []byte) {
	var key []byte
	if n%5 != 0 {
		key = []byte("key-" + strconv.Itoa(n))
	}
	return key, []byte("value-" + strconv.Itoa(n))
}

// Checks what a consumer reads against what was produced.
type checker struct {
	client string
	want   int
	seen   map[int]bool
	next   map[int32]int64
}

func newChecker(client string, want int) *checker {
	return &checker{client: client, want: want, seen: map[int]bool{}, next: map[int32]int64{}}
}

func (c *checker) done() bool { return len(c.seen) == c.want }

func (c *checker) check(partition int32, offset int64, key, value []byte, headers map[string][]byte, at time.Time) error {
	if offset < c.next[partition] {
		return fmt.Errorf("partition %d went back to offset %d", partition, offset)
	}
	c.next[partition] = offset + 1
	if string(headers["client"]) != c.client {
		return nil
	}
	n := headers["n"]
	number, err := strconv.Atoi(string(n))
	if err != nil || number < 0 || number >= c.want {
		return fmt.Errorf("partition %d offset %d: bad header n %q", partition, offset, n)
	}
	wantKey, wantValue := record(number)
	if (wantKey == nil) != (key == nil) || !bytes.Equal(key, wantKey) || !bytes.Equal(value, wantValue) {
		return fmt.Errorf("record %d differs: key %q value %q", number, key, value)
	}
	if at.UnixMilli() <= 0 {
		return fmt.Errorf("record %d has no timestamp", number)
	}
	if c.seen[number] {
		return fmt.Errorf("record %d twice", number)
	}
	c.seen[number] = true
	return nil
}

func franz(ctx context.Context, bootstrap, topic string, count int, codecs []string) error {
	for index, name := range codecs {
		var codec kgo.CompressionCodec
		switch name {
		case "none":
			codec = kgo.NoCompression()
		case "gzip":
			codec = kgo.GzipCompression()
		case "snappy":
			codec = kgo.SnappyCompression()
		case "lz4":
			codec = kgo.Lz4Compression()
		case "zstd":
			codec = kgo.ZstdCompression()
		default:
			return fmt.Errorf("unknown codec %q", name)
		}
		producer, err := newClient(
			bootstrap,
			kgo.DefaultProduceTopic(topic),
			kgo.ProducerBatchCompression(codec),
			kgo.RequiredAcks(kgo.AllISRAcks()),
		)
		if err != nil {
			return err
		}
		var wait sync.WaitGroup
		var lock sync.Mutex
		var failed error
		for n := index * count; n < (index+1)*count; n++ {
			key, value := record(n)
			sent := &kgo.Record{
				Key:   key,
				Value: value,
				Headers: []kgo.RecordHeader{
					{Key: "client", Value: []byte("franz")},
					{Key: "n", Value: []byte(strconv.Itoa(n))},
				},
			}
			wait.Add(1)
			producer.Produce(ctx, sent, func(sent *kgo.Record, err error) {
				defer wait.Done()
				if err == nil && sent.Offset < 0 {
					err = fmt.Errorf("no offset")
				}
				if err != nil {
					lock.Lock()
					if failed == nil {
						failed = fmt.Errorf("produce %s: %w", name, err)
					}
					lock.Unlock()
				}
			})
		}
		wait.Wait()
		producer.Close()
		if failed != nil {
			return failed
		}
	}
	consumer, err := newClient(
		bootstrap,
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return err
	}
	defer consumer.Close()
	checked := newChecker("franz", count*len(codecs))
	return franzPoll(ctx, consumer, checked, checked.want)
}

func saramaRun(ctx context.Context, bootstrap, topic string, count int, codecs []string) error {
	brokers := []string{bootstrap}
	for index, name := range codecs {
		config := newConfig()
		config.Producer.RequiredAcks = sarama.WaitForAll
		config.Producer.Return.Successes = true
		switch name {
		case "none":
			config.Producer.Compression = sarama.CompressionNone
		case "gzip":
			config.Producer.Compression = sarama.CompressionGZIP
		case "snappy":
			config.Producer.Compression = sarama.CompressionSnappy
		case "lz4":
			config.Producer.Compression = sarama.CompressionLZ4
		case "zstd":
			config.Producer.Compression = sarama.CompressionZSTD
		default:
			return fmt.Errorf("unknown codec %q", name)
		}
		producer, err := sarama.NewSyncProducer(brokers, config)
		if err != nil {
			return err
		}
		messages := make([]*sarama.ProducerMessage, 0, count)
		for n := index * count; n < (index+1)*count; n++ {
			key, value := record(n)
			message := &sarama.ProducerMessage{
				Topic: topic,
				Value: sarama.ByteEncoder(value),
				Headers: []sarama.RecordHeader{
					{Key: []byte("client"), Value: []byte("sarama")},
					{Key: []byte("n"), Value: []byte(strconv.Itoa(n))},
				},
			}
			if key != nil {
				message.Key = sarama.ByteEncoder(key)
			}
			messages = append(messages, message)
		}
		if err := producer.SendMessages(messages); err != nil {
			return fmt.Errorf("produce %s: %w", name, err)
		}
		for _, message := range messages {
			if message.Offset < 0 {
				return fmt.Errorf("produce %s: no offset", name)
			}
		}
		if err := producer.Close(); err != nil {
			return err
		}
	}
	config := newConfig()
	config.Consumer.Return.Errors = true
	consumer, err := sarama.NewConsumer(brokers, config)
	if err != nil {
		return err
	}
	partitions, err := consumer.Partitions(topic)
	if err != nil {
		return err
	}
	read := make(chan *sarama.ConsumerMessage)
	failed := make(chan error, len(partitions))
	for _, partition := range partitions {
		reader, err := consumer.ConsumePartition(topic, partition, sarama.OffsetOldest)
		if err != nil {
			return err
		}
		go func() {
			for message := range reader.Messages() {
				read <- message
			}
		}()
		go func() {
			for err := range reader.Errors() {
				failed <- err
			}
		}()
	}
	checked := newChecker("sarama", count*len(codecs))
	for !checked.done() {
		select {
		case message := <-read:
			headers := map[string][]byte{}
			for _, header := range message.Headers {
				headers[string(header.Key)] = header.Value
			}
			err := checked.check(message.Partition, message.Offset, message.Key, message.Value, headers, message.Timestamp)
			if err != nil {
				return err
			}
		case err := <-failed:
			return err
		case <-ctx.Done():
			return fmt.Errorf("read %d of %d records", len(checked.seen), checked.want)
		}
	}
	return nil
}
