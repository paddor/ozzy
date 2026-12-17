package main

// The cluster through DescribeCluster, which must name the same brokers and
// cluster ID as Metadata. The controller is any one of them: each gateway
// names itself, as a KRaft broker names any live broker.

import (
	"context"
	"fmt"
	"reflect"
	"sort"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func franzCluster(ctx context.Context, bootstrap string) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(bootstrap))
	if err != nil {
		return err
	}
	defer client.Close()
	metadata, err := kmsg.NewPtrMetadataRequest().RequestWith(ctx, client)
	if err != nil {
		return fmt.Errorf("metadata: %w", err)
	}
	described, err := kmsg.NewPtrDescribeClusterRequest().RequestWith(ctx, client)
	if err != nil {
		return fmt.Errorf("describe cluster: %w", err)
	}
	if described.ErrorCode != 0 {
		return fmt.Errorf("describe cluster: error %d", described.ErrorCode)
	}
	listed := func(brokers []string) []string {
		sort.Strings(brokers)
		return brokers
	}
	var want, got []string
	for _, broker := range metadata.Brokers {
		want = append(want, fmt.Sprintf("%d %s:%d", broker.NodeID, broker.Host, broker.Port))
	}
	for _, broker := range described.Brokers {
		got = append(got, fmt.Sprintf("%d %s:%d", broker.NodeID, broker.Host, broker.Port))
	}
	if !reflect.DeepEqual(listed(want), listed(got)) || len(got) == 0 {
		return fmt.Errorf("describe cluster names %v, metadata %v", got, want)
	}
	if metadata.ClusterID == nil || described.ClusterID != *metadata.ClusterID {
		return fmt.Errorf("describe cluster ID %q, metadata %v", described.ClusterID, metadata.ClusterID)
	}
	controller := false
	for _, broker := range described.Brokers {
		controller = controller || broker.NodeID == described.ControllerID
	}
	if !controller {
		return fmt.Errorf("controller %d is none of %v", described.ControllerID, got)
	}
	return nil
}
