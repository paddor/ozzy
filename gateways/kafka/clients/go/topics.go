package main

// Topic administration. franz-go creates a topic with raw requests at its
// newest versions, changes its retention, produces to it and reads it back,
// and deletes it by ID. Sarama creates, lists, changes, gives more partitions
// to, and deletes one through its cluster admin, at the versions its default
// protocol version takes.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/IBM/sarama"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Records produced to a created topic and read back.
const madeRecords = 20

func franzCreate(ctx context.Context, client *kgo.Client, name string) (*kmsg.CreateTopicsResponseTopic, error) {
	request := kmsg.NewPtrCreateTopicsRequest()
	topic := kmsg.NewCreateTopicsRequestTopic()
	topic.Topic = name
	topic.NumPartitions = 2
	topic.ReplicationFactor = -1
	config := kmsg.NewCreateTopicsRequestTopicConfig()
	config.Name = "retention.ms"
	retention := "60000"
	config.Value = &retention
	topic.Configs = append(topic.Configs, config)
	request.Topics = append(request.Topics, topic)
	request.TimeoutMillis = 30000
	answer, err := request.RequestWith(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("create topics: %w", err)
	}
	if len(answer.Topics) != 1 {
		return nil, fmt.Errorf("create topics: %+v", answer.Topics)
	}
	return &answer.Topics[0], nil
}

// Set every config of a created topic anew: its retention.
func franzRetain(ctx context.Context, client *kgo.Client, name, retention string) error {
	request := kmsg.NewPtrAlterConfigsRequest()
	resource := kmsg.NewAlterConfigsRequestResource()
	resource.ResourceType = kmsg.ConfigResourceTypeTopic
	resource.ResourceName = name
	config := kmsg.NewAlterConfigsRequestResourceConfig()
	config.Name = "retention.ms"
	config.Value = &retention
	resource.Configs = append(resource.Configs, config)
	request.Resources = append(request.Resources, resource)
	answer, err := request.RequestWith(ctx, client)
	if err != nil {
		return fmt.Errorf("alter configs: %w", err)
	}
	if len(answer.Resources) != 1 || answer.Resources[0].ErrorCode != 0 {
		return fmt.Errorf("alter configs: %+v", answer.Resources)
	}
	return nil
}

// The topics a Metadata request for every topic lists.
func franzListed(ctx context.Context, client *kgo.Client) ([]string, error) {
	metadata, err := kmsg.NewPtrMetadataRequest().RequestWith(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("metadata: %w", err)
	}
	var names []string
	for _, topic := range metadata.Topics {
		if topic.Topic != nil {
			names = append(names, *topic.Topic)
		}
	}
	return names, nil
}

// Wait until check passes, or return what it last found wrong. The gateway
// that takes a change answers once its own broker applied it. Any gateway
// answers a listing, and the brokers beside the others follow.
func settled(check func() error) error {
	deadline := time.Now().Add(10 * time.Second)
	for {
		err := check()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func franzTopics(ctx context.Context, bootstrap string) error {
	const name = "franz-made"
	client, err := newClient(bootstrap, kgo.DefaultProduceTopic(name),
		kgo.ConsumeTopics(name), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		return err
	}
	defer client.Close()
	made, err := franzCreate(ctx, client, name)
	if err != nil {
		return err
	}
	if made.ErrorCode != 0 || made.NumPartitions != 2 || made.TopicID == [16]byte{} {
		return fmt.Errorf("create topics: %+v", made)
	}
	retention := ""
	for _, config := range made.Configs {
		if config.Name == "retention.ms" && config.Value != nil {
			retention = *config.Value
		}
	}
	if retention != "60000" {
		return fmt.Errorf("created with configs %+v", made.Configs)
	}
	again, err := franzCreate(ctx, client, name)
	if err != nil {
		return err
	}
	if again.ErrorCode != kerr.TopicAlreadyExists.Code {
		return fmt.Errorf("create again: error %d", again.ErrorCode)
	}
	if err := settled(func() error {
		listed, err := franzListed(ctx, client)
		if err != nil || !slices.Contains(listed, name) {
			return fmt.Errorf("listed %v (%v) without %s", listed, err, name)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := franzRetain(ctx, client, name, "120000"); err != nil {
		return err
	}
	// A client learns of a new topic as it would of any.
	for n := range madeRecords {
		key, value := record(n)
		produced := client.ProduceSync(ctx, &kgo.Record{Key: key, Value: value})
		if err := produced.FirstErr(); err != nil {
			return fmt.Errorf("produce to %s: %w", name, err)
		}
	}
	read := 0
	for read < madeRecords {
		fetches := client.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("read %d of %d from %s: %w", read, madeRecords, name, err)
		}
		fetches.EachRecord(func(*kgo.Record) { read++ })
	}
	request := kmsg.NewPtrDeleteTopicsRequest()
	topic := kmsg.NewDeleteTopicsRequestTopic()
	topic.TopicID = made.TopicID
	request.Topics = append(request.Topics, topic)
	request.TimeoutMillis = 30000
	deleted, err := request.RequestWith(ctx, client)
	if err != nil {
		return fmt.Errorf("delete topics: %w", err)
	}
	if len(deleted.Topics) != 1 || deleted.Topics[0].ErrorCode != 0 ||
		deleted.Topics[0].Topic == nil || *deleted.Topics[0].Topic != name {
		return fmt.Errorf("delete topics: %+v", deleted.Topics)
	}
	return settled(func() error {
		listed, err := franzListed(ctx, client)
		if err != nil || slices.Contains(listed, name) {
			return fmt.Errorf("listed %v (%v) after deleting %s", listed, err, name)
		}
		return nil
	})
}

// Wait until any gateway lists the topic with this many partitions.
func saramaListed(admin sarama.ClusterAdmin, name string, partitions int32) error {
	return settled(func() error {
		listed, err := admin.ListTopics()
		if made, ok := listed[name]; err != nil || !ok || made.NumPartitions != partitions {
			return fmt.Errorf("listed %v (%v) without %d partitions of %s", listed, err, partitions, name)
		}
		return nil
	})
}

func saramaTopics(admin sarama.ClusterAdmin) error {
	const name = "sarama-made"
	brokers, _, err := admin.DescribeCluster()
	if err != nil {
		return fmt.Errorf("describe cluster: %w", err)
	}
	retention := "60000"
	detail := &sarama.TopicDetail{
		NumPartitions:     2,
		ReplicationFactor: int16(len(brokers)),
		ConfigEntries:     map[string]*string{"retention.ms": &retention},
	}
	if err := admin.CreateTopic(name, detail, false); err != nil {
		return fmt.Errorf("create topic: %w", err)
	}
	if err := admin.CreateTopic(name, detail, false); !errors.Is(err, sarama.ErrTopicAlreadyExists) {
		return fmt.Errorf("create again: %v", err)
	}
	if err := saramaListed(admin, name, 2); err != nil {
		return err
	}
	longer := "120000"
	change := map[string]*string{"retention.ms": &longer}
	if err := admin.AlterConfig(sarama.TopicResource, name, change, false); err != nil {
		return fmt.Errorf("alter config: %w", err)
	}
	if err := settled(func() error {
		resource := sarama.ConfigResource{Type: sarama.TopicResource, Name: name}
		entries, err := admin.DescribeConfig(resource)
		for _, entry := range entries {
			if err == nil && entry.Name == "retention.ms" && entry.Value == longer {
				return nil
			}
		}
		return fmt.Errorf("%s described with %+v (%v)", name, entries, err)
	}); err != nil {
		return err
	}
	if err := admin.CreatePartitions(name, 4, nil, false); err != nil {
		return fmt.Errorf("create partitions: %w", err)
	}
	if err := saramaListed(admin, name, 4); err != nil {
		return err
	}
	if err := admin.DeleteTopic(name); err != nil {
		return fmt.Errorf("delete topic: %w", err)
	}
	return settled(func() error {
		listed, err := admin.ListTopics()
		if _, ok := listed[name]; err != nil || ok {
			return fmt.Errorf("listed %v (%v) after deleting %s", listed, err, name)
		}
		return nil
	})
}
