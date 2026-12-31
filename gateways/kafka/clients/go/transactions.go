package main

// Transactions. franz-go copies its records from the test topic to another:
// each transaction commits what it wrote with how far it read, and the first
// one is aborted. Sarama aborts and commits records of its own, with offsets
// for a group, and is fenced by a second producer.

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/IBM/sarama"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	rounds  = 3
	inRound = 300
)

// The offset after the last record of each of the topic's two partitions.
func franzEnds(ctx context.Context, client *kgo.Client, name string) (int64, error) {
	request := kmsg.NewPtrListOffsetsRequest()
	request.ReplicaID = -1
	topic := kmsg.NewListOffsetsRequestTopic()
	topic.Topic = name
	for number := range int32(2) {
		partition := kmsg.NewListOffsetsRequestTopicPartition()
		partition.Partition = number
		partition.Timestamp = -1
		topic.Partitions = append(topic.Partitions, partition)
	}
	request.Topics = append(request.Topics, topic)
	answer, err := request.RequestWith(ctx, client)
	if err != nil {
		return 0, fmt.Errorf("list offsets: %w", err)
	}
	sum := int64(0)
	for _, topic := range answer.Topics {
		for _, partition := range topic.Partitions {
			if partition.ErrorCode != 0 {
				return 0, fmt.Errorf("list offsets: %+v", partition)
			}
			sum += partition.Offset
		}
	}
	return sum, nil
}

func franzTransactions(ctx context.Context, bootstrap, source string, want int) error {
	const name = "franz-transactions"
	admin, err := newClient(bootstrap)
	if err != nil {
		return err
	}
	defer admin.Close()
	made, err := franzCreate(ctx, admin, name)
	if err != nil || made.ErrorCode != 0 {
		return fmt.Errorf("create %s: %+v %w", name, made, err)
	}
	if err := franzCopy(ctx, bootstrap, source, name, want); err != nil {
		return fmt.Errorf("copy in transactions: %w", err)
	}
	reader, err := newClient(
		bootstrap,
		kgo.ConsumeTopics(name),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)
	if err != nil {
		return err
	}
	defer reader.Close()
	checked := newChecker("franz", want)
	if err := franzPoll(ctx, reader, checked, want); err != nil {
		return fmt.Errorf("read copies: %w", err)
	}
	if ends, err := franzEnds(ctx, reader, name); err != nil || ends != int64(want) {
		return fmt.Errorf("%d records in %s, not %d (%w)", ends, name, want, err)
	}
	request := kmsg.NewPtrDeleteTopicsRequest()
	topic := kmsg.NewDeleteTopicsRequestTopic()
	topic.TopicID = made.TopicID
	request.Topics = append(request.Topics, topic)
	request.TimeoutMillis = 30000
	_, err = request.RequestWith(ctx, admin)
	return err
}

func franzCopy(ctx context.Context, bootstrap, source, name string, want int) error {
	options := []kgo.Opt{
		kgo.TransactionalID(groupOf("franz-transactions")),
		kgo.ConsumerGroup(groupOf("franz-transactions")),
		kgo.ConsumeTopics(source),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.RequireStableFetchOffsets(),
		kgo.DefaultProduceTopic(name),
	}
	session, err := newSession(bootstrap, options...)
	if err != nil {
		return err
	}
	defer session.Close()
	copied, aborted := 0, false
	for copied < want {
		fetches := session.PollRecords(ctx, 3000)
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("copied %d of %d: %w", copied, want, err)
		}
		if err := session.Begin(); err != nil {
			return err
		}
		staged := 0
		produced := kgo.AbortingFirstErrPromise(session.Client())
		fetches.EachRecord(func(read *kgo.Record) {
			for _, header := range read.Headers {
				if header.Key == "client" && string(header.Value) == "franz" {
					copied := &kgo.Record{Key: read.Key, Value: read.Value, Headers: read.Headers}
					session.Produce(ctx, copied, produced.Promise())
					staged++
				}
			}
		})
		if err := produced.Err(); err != nil {
			return fmt.Errorf("produce: %w", err)
		}
		how := kgo.TryCommit
		if !aborted && staged > 0 {
			how = kgo.TryAbort
		}
		committed, err := session.End(ctx, how)
		if err != nil {
			return fmt.Errorf("end: %w", err)
		}
		if committed {
			copied += staged
		} else if how == kgo.TryAbort {
			// It reads the same records again.
			aborted = true
		}
	}
	return nil
}

func saramaTransactional(brokers []string) (sarama.SyncProducer, error) {
	config := newConfig()
	config.Producer.Transaction.ID = groupOf("sarama-transactions")
	config.Producer.Idempotent = true
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Return.Successes = true
	config.Producer.Partitioner = sarama.NewManualPartitioner
	config.Net.MaxOpenRequests = 1
	return sarama.NewSyncProducer(brokers, config)
}

func saramaRound(producer sarama.SyncProducer, topic, what string) error {
	if err := producer.BeginTxn(); err != nil {
		return err
	}
	var messages []*sarama.ProducerMessage
	for n := range inRound {
		value := sarama.StringEncoder(what + strconv.Itoa(n))
		messages = append(messages, &sarama.ProducerMessage{Topic: topic, Partition: int32(n % 2), Value: value})
	}
	return producer.SendMessages(messages)
}

func saramaTransactions(ctx context.Context, bootstrap, source string) error {
	const name = "sarama-transactions"
	brokers, group := []string{bootstrap}, groupOf("sarama-transactions")
	admin, err := sarama.NewClusterAdmin(brokers, newConfig())
	if err != nil {
		return err
	}
	defer admin.Close()
	known, _, err := admin.DescribeCluster()
	if err != nil {
		return err
	}
	detail := &sarama.TopicDetail{NumPartitions: 2, ReplicationFactor: int16(len(known))}
	if err := admin.CreateTopic(name, detail, false); err != nil {
		return fmt.Errorf("create topic: %w", err)
	}
	if err := saramaListed(admin, name, 2); err != nil {
		return err
	}
	first, err := saramaTransactional(brokers)
	if err != nil {
		return fmt.Errorf("transactional producer: %w", err)
	}
	if err := saramaRound(first, name, "aborted-"); err != nil {
		return fmt.Errorf("produce: %w", err)
	}
	if err := first.AbortTxn(); err != nil {
		return fmt.Errorf("abort: %w", err)
	}
	for round := range rounds {
		if err := saramaRound(first, name, strconv.Itoa(round)+"-"); err != nil {
			return fmt.Errorf("produce: %w", err)
		}
		offset := []*sarama.PartitionOffsetMetadata{{Partition: 0, Offset: int64(round) + 1, LeaderEpoch: -1}}
		offsets := map[string][]*sarama.PartitionOffsetMetadata{source: offset}
		if err := first.AddOffsetsToTxn(offsets, group); err != nil {
			return fmt.Errorf("offsets: %w", err)
		}
		if err := first.CommitTxn(); err != nil {
			return fmt.Errorf("commit: %w", err)
		}
	}
	offsets, err := admin.ListConsumerGroupOffsets(group, map[string][]int32{source: {0}})
	if err != nil {
		return err
	}
	if block := offsets.GetBlock(source, 0); block == nil || block.Offset != rounds {
		return fmt.Errorf("committed offset %+v", block)
	}
	if err := saramaRound(first, name, "fenced-"); err != nil {
		return fmt.Errorf("produce: %w", err)
	}
	second, err := saramaTransactional(brokers)
	if err != nil {
		return fmt.Errorf("second producer: %w", err)
	}
	if err := first.CommitTxn(); err == nil {
		return errors.New("a fenced producer committed")
	}
	// It cannot finish its transaction, and says so.
	_ = first.Close()
	if err := second.Close(); err != nil {
		return err
	}
	if err := saramaCommitted(ctx, brokers, name); err != nil {
		return err
	}
	if err := admin.DeleteConsumerGroup(group); err != nil {
		return err
	}
	return admin.DeleteTopic(name)
}

// Read all of the topic: each partition has the committed records in order,
// and nothing else.
func saramaCommitted(ctx context.Context, brokers []string, name string) error {
	config := newConfig()
	config.Consumer.IsolationLevel = sarama.ReadCommitted
	client, err := sarama.NewClient(brokers, config)
	if err != nil {
		return err
	}
	defer client.Close()
	consumer, err := sarama.NewConsumerFromClient(client)
	if err != nil {
		return err
	}
	for number := range int32(2) {
		end, err := client.GetOffset(name, number, sarama.OffsetNewest)
		if err != nil || end != rounds*inRound/2 {
			return fmt.Errorf("partition %d ends at %d (%w)", number, end, err)
		}
		reader, err := consumer.ConsumePartition(name, number, sarama.OffsetOldest)
		if err != nil {
			return err
		}
		for index := range int(end) {
			round, n := index/(inRound/2), 2*(index%(inRound/2))+int(number)
			want := fmt.Sprintf("%d-%d", round, n)
			select {
			case message := <-reader.Messages():
				if string(message.Value) != want {
					return fmt.Errorf("partition %d has %s, not %s", number, message.Value, want)
				}
			case <-ctx.Done():
				return fmt.Errorf("partition %d: no %s", number, want)
			}
		}
		if err := reader.Close(); err != nil {
			return err
		}
	}
	return nil
}
