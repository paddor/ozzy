package main

// Two members of one consumer group read a client's records in turn: the
// first reads half and commits, then leaves; the second resumes at the
// commit and reads the rest. The checker spans both members, so a record
// read twice or a member going back before the commit fails the run.

import (
	"context"
	"fmt"
	"sync"

	"github.com/IBM/sarama"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The group of one client's run.
func groupOf(client string) string { return "group-" + client }

// Poll until the checker has seen `until` records.
func franzPoll(ctx context.Context, consumer *kgo.Client, checked *checker, until int) error {
	for len(checked.seen) < until {
		fetches := consumer.PollFetches(ctx)
		if ctx.Err() != nil {
			return fmt.Errorf("read %d of %d records", len(checked.seen), until)
		}
		var failed error
		fetches.EachError(func(topic string, partition int32, err error) {
			if failed == nil {
				failed = fmt.Errorf("fetch %s/%d: %w", topic, partition, err)
			}
		})
		fetches.EachRecord(func(read *kgo.Record) {
			headers := map[string][]byte{}
			for _, header := range read.Headers {
				headers[header.Key] = header.Value
			}
			if failed == nil {
				failed = checked.check(read.Partition, read.Offset, read.Key, read.Value, headers, read.Timestamp)
			}
		})
		if failed != nil {
			return failed
		}
	}
	return nil
}

func franzGroup(ctx context.Context, bootstrap, topic string, want int) error {
	checked := newChecker("franz", want)
	for _, until := range []int{want / 2, want} {
		member, err := kgo.NewClient(
			kgo.SeedBrokers(bootstrap),
			kgo.ConsumerGroup(groupOf("franz")),
			kgo.ConsumeTopics(topic),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			kgo.DisableAutoCommit(),
		)
		if err != nil {
			return err
		}
		err = franzPoll(ctx, member, checked, until)
		if err == nil {
			err = member.CommitUncommittedOffsets(ctx)
		}
		member.Close()
		if err != nil {
			return fmt.Errorf("group: %w", err)
		}
	}
	return nil
}

// One Sarama group member: it checks and marks records until the checker
// has seen `until`, then commits and stops taking more.
type saramaMember struct {
	lock     sync.Mutex
	checked  *checker
	until    int
	finished bool
	failed   error
	done     chan struct{}
}

func (m *saramaMember) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (m *saramaMember) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (m *saramaMember) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case message, ok := <-claim.Messages():
			if !ok || m.take(session, message) {
				return nil
			}
		case <-session.Context().Done():
			return nil
		}
	}
}

// Check and mark one record, under the lock so the commit covers every
// marked record. True once the member is finished.
func (m *saramaMember) take(session sarama.ConsumerGroupSession, message *sarama.ConsumerMessage) bool {
	m.lock.Lock()
	defer m.lock.Unlock()
	if m.finished {
		return true
	}
	headers := map[string][]byte{}
	for _, header := range message.Headers {
		headers[string(header.Key)] = header.Value
	}
	err := m.checked.check(message.Partition, message.Offset, message.Key, message.Value, headers, message.Timestamp)
	if err == nil {
		session.MarkMessage(message, "")
		if len(m.checked.seen) < m.until {
			return false
		}
		session.Commit()
	}
	m.failed = err
	m.finished = true
	close(m.done)
	return true
}

func saramaGroup(ctx context.Context, bootstrap, topic string, want int) error {
	brokers := []string{bootstrap}
	group := groupOf("sarama")
	checked := newChecker("sarama", want)
	for _, until := range []int{want / 2, want} {
		if err := saramaMemberRun(ctx, brokers, group, topic, checked, until); err != nil {
			return fmt.Errorf("group: %w", err)
		}
	}
	admin, err := sarama.NewClusterAdmin(brokers, sarama.NewConfig())
	if err != nil {
		return err
	}
	defer admin.Close()
	listed, err := admin.ListConsumerGroups()
	if err != nil {
		return err
	}
	if _, ok := listed[group]; !ok {
		return fmt.Errorf("group not listed: %v", listed)
	}
	described, err := admin.DescribeConsumerGroups([]string{group})
	if err != nil {
		return err
	}
	if len(described) != 1 || described[0].State != "Empty" {
		return fmt.Errorf("group after its members left: %+v", described)
	}
	offsets, err := admin.ListConsumerGroupOffsets(group, nil)
	if err != nil {
		return err
	}
	for partition, next := range checked.next {
		block := offsets.GetBlock(topic, partition)
		if block == nil || block.Offset != next {
			return fmt.Errorf("admin sees %+v at partition %d, not %d", block, partition, next)
		}
	}
	if err := saramaDelete(admin, group, topic, checked); err != nil {
		return err
	}
	if err := saramaConfigs(admin, topic); err != nil {
		return err
	}
	return saramaTopics(admin)
}

// Delete one offset of the group, then the group.
func saramaDelete(admin sarama.ClusterAdmin, group, topic string, checked *checker) error {
	first := int32(-1)
	for partition := range checked.next {
		first = max(first, partition)
	}
	if err := admin.DeleteConsumerGroupOffset(group, topic, first); err != nil {
		return fmt.Errorf("delete offset: %w", err)
	}
	offsets, err := admin.ListConsumerGroupOffsets(group, nil)
	if err != nil {
		return err
	}
	if block := offsets.GetBlock(topic, first); block != nil && block.Offset != -1 {
		return fmt.Errorf("partition %d kept %+v after its deletion", first, block)
	}
	if err := admin.DeleteConsumerGroup(group); err != nil {
		return fmt.Errorf("delete group: %w", err)
	}
	listed, err := admin.ListConsumerGroups()
	if err != nil {
		return err
	}
	if _, ok := listed[group]; ok {
		return fmt.Errorf("group listed after its deletion: %v", listed)
	}
	return nil
}

// Join the group as one member and read until `until` records were seen.
func saramaMemberRun(ctx context.Context, brokers []string, group, topic string, checked *checker, until int) error {
	config := sarama.NewConfig()
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Consumer.Offsets.AutoCommit.Enable = false
	consumer, err := sarama.NewConsumerGroup(brokers, group, config)
	if err != nil {
		return err
	}
	member := &saramaMember{checked: checked, until: until, done: make(chan struct{})}
	session, stop := context.WithCancel(ctx)
	consumed := make(chan error, 1)
	go func() {
		for session.Err() == nil {
			if err := consumer.Consume(session, []string{topic}, member); err != nil && session.Err() == nil {
				consumed <- err
				return
			}
		}
		consumed <- nil
	}()
	select {
	case <-member.done:
		err = member.failed
	case err = <-consumed:
	case <-ctx.Done():
		member.lock.Lock()
		err = fmt.Errorf("read %d of %d records", len(checked.seen), until)
		member.lock.Unlock()
	}
	stop()
	if closed := consumer.Close(); err == nil {
		err = closed
	}
	return err
}
