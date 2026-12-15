package main

// Topic configs through DescribeConfigs: franz-go asks at the newest
// version it knows, Sarama at the one its default protocol version takes.

import (
	"context"
	"fmt"
	"strconv"

	"github.com/IBM/sarama"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Check what every client must be told of the topic.
func checkConfigs(configs map[string]string) error {
	if configs["cleanup.policy"] != "delete" {
		return fmt.Errorf("configs %v: cleanup.policy is not delete", configs)
	}
	segment, err := strconv.ParseInt(configs["segment.bytes"], 10, 64)
	if err != nil || segment <= 0 {
		return fmt.Errorf("configs %v: no segment.bytes", configs)
	}
	return nil
}

func franzConfigs(ctx context.Context, bootstrap, topic string) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(bootstrap))
	if err != nil {
		return err
	}
	defer client.Close()
	request := kmsg.NewPtrDescribeConfigsRequest()
	resource := kmsg.NewDescribeConfigsRequestResource()
	resource.ResourceType = kmsg.ConfigResourceTypeTopic
	resource.ResourceName = topic
	request.Resources = append(request.Resources, resource)
	answer, err := request.RequestWith(ctx, client)
	if err != nil {
		return fmt.Errorf("describe configs: %w", err)
	}
	if len(answer.Resources) != 1 || answer.Resources[0].ErrorCode != 0 {
		return fmt.Errorf("describe configs: %+v", answer.Resources)
	}
	configs := map[string]string{}
	for _, config := range answer.Resources[0].Configs {
		if config.Value != nil {
			configs[config.Name] = *config.Value
		}
	}
	return checkConfigs(configs)
}

func saramaConfigs(admin sarama.ClusterAdmin, topic string) error {
	entries, err := admin.DescribeConfig(sarama.ConfigResource{Type: sarama.TopicResource, Name: topic})
	if err != nil {
		return fmt.Errorf("describe configs: %w", err)
	}
	configs := map[string]string{}
	for _, entry := range entries {
		configs[entry.Name] = entry.Value
	}
	return checkConfigs(configs)
}
