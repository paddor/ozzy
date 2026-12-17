package main

// A consumer group through faults. Two member processes share a group;
// the driver kills one with SIGKILL, then asks the test to stop the broker
// beside the group's coordinator (mode "move") or to restart that gateway
// (mode "restart"), producing more records after each step. Every record
// must be read at least once. Records the killed member read after its
// last commit may be read twice. Then the other member leaves and a fresh
// one must resume at the commits that outlived the fault.
//
// The driver prints "takeover ADDRESS" and waits for one line on stdin
// once that is done. The coordinator must then move, or stay, and give
// the commits made before.
//
// One idempotent producer writes to TOPIC-steady all through the
// takeover. That topic deduplicates, so at the end a read of it without
// a group must find every record exactly once: retries through another
// gateway are stored once.

import (
	"bufio"
	"context"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"github.com/twmb/franz-go/pkg/kgo"
)

const chaosGroup = "group-chaos"

// One group member until its stdin closes: it prints "assigned N" when
// its partitions change, "n NUMBER" per chaos record, and commits after
// every poll and before it leaves.
func member(bootstrap, topic string) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
		cancel()
	}()
	var out sync.Mutex
	say := func(format string, args ...any) {
		out.Lock()
		defer out.Unlock()
		fmt.Printf(format+"\n", args...)
	}
	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(bootstrap),
		kgo.ConsumerGroup(chaosGroup),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.SessionTimeout(6*time.Second),
		kgo.HeartbeatInterval(time.Second),
		kgo.OnPartitionsAssigned(func(ctx context.Context, client *kgo.Client, owned map[string][]int32) {
			say("assigned %d", len(owned[topic]))
		}),
	)
	if err != nil {
		return err
	}
	defer consumer.Close()
	for ctx.Err() == nil {
		fetches := consumer.PollFetches(ctx)
		fetches.EachRecord(func(read *kgo.Record) {
			for _, header := range read.Headers {
				if header.Key == "chaos" {
					say("n %s", header.Value)
				}
			}
		})
		if ctx.Err() == nil {
			if err := consumer.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
				say("commit failed: %v", err)
			}
		}
	}
	// A member that leaves commits what it read first.
	final, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	if err := consumer.CommitUncommittedOffsets(final); err != nil {
		say("commit failed: %v", err)
	}
	return nil
}

// A member process and what it reports.
type running struct {
	command  *exec.Cmd
	stdin    interface{ Close() error }
	assigned int
	read     int
	done     chan struct{}
}

// Records read by every member, by number.
type tally struct {
	lock    sync.Mutex
	seen    map[int]int
	members []*running
	changed chan struct{}
}

func (t *tally) wake() {
	select {
	case t.changed <- struct{}{}:
	default:
	}
}

func (t *tally) start(bootstrap, topic string) (*running, error) {
	command := exec.Command(os.Args[0], "member", bootstrap, topic)
	stdin, err := command.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		return nil, err
	}
	command.Stderr = os.Stderr
	if err := command.Start(); err != nil {
		return nil, err
	}
	one := &running{command: command, stdin: stdin, done: make(chan struct{})}
	t.lock.Lock()
	t.members = append(t.members, one)
	t.lock.Unlock()
	go func() {
		defer close(one.done)
		lines := bufio.NewScanner(stdout)
		for lines.Scan() {
			fields := strings.Fields(lines.Text())
			if len(fields) != 2 {
				fmt.Fprintf(os.Stderr, "member: %s\n", lines.Text())
				continue
			}
			value, err := strconv.Atoi(fields[1])
			if err != nil {
				continue
			}
			t.lock.Lock()
			switch fields[0] {
			case "assigned":
				one.assigned = value
			case "n":
				one.read++
				t.seen[value]++
			}
			t.lock.Unlock()
			t.wake()
		}
	}()
	return one, nil
}

// Wait until `ready` holds, under the lock.
func (t *tally) until(ctx context.Context, what string, ready func() bool) error {
	for {
		t.lock.Lock()
		done := ready()
		t.lock.Unlock()
		if done {
			return nil
		}
		select {
		case <-t.changed:
		case <-time.After(100 * time.Millisecond):
		case <-ctx.Done():
			return fmt.Errorf("waiting for %s", what)
		}
	}
}

// Every number below `want` was read.
func (t *tally) complete(want int) func() bool {
	return func() bool {
		for n := 0; n < want; n++ {
			if t.seen[n] == 0 {
				return false
			}
		}
		return true
	}
}

func chaosProduce(ctx context.Context, bootstrap, topic string, from, count int) error {
	producer, err := kgo.NewClient(
		kgo.SeedBrokers(bootstrap),
		kgo.DefaultProduceTopic(topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		return err
	}
	defer producer.Close()
	records := make([]*kgo.Record, 0, count)
	for n := from; n < from+count; n++ {
		// Keyed, so they spread over every partition.
		records = append(records, &kgo.Record{
			Key:     []byte(strconv.Itoa(n)),
			Value:   []byte("chaos-" + strconv.Itoa(n)),
			Headers: []kgo.RecordHeader{{Key: "chaos", Value: []byte(strconv.Itoa(n))}},
		})
	}
	return producer.ProduceSync(ctx, records...).FirstErr()
}

// The chaos group's committed offset per partition of `topic`, -1 for
// none.
func committed(bootstrap, topic string) (map[int32]int64, error) {
	client, err := sarama.NewClient([]string{bootstrap}, sarama.NewConfig())
	if err != nil {
		return nil, err
	}
	defer client.Close()
	partitions, err := client.Partitions(topic)
	if err != nil {
		return nil, err
	}
	admin, err := sarama.NewClusterAdminFromClient(client)
	if err != nil {
		return nil, err
	}
	answer, err := admin.ListConsumerGroupOffsets(chaosGroup, map[string][]int32{topic: partitions})
	if err != nil {
		return nil, err
	}
	if answer.Err != sarama.ErrNoError {
		return nil, answer.Err
	}
	offsets := map[int32]int64{}
	for _, partition := range partitions {
		block := answer.GetBlock(topic, partition)
		if block == nil {
			return nil, fmt.Errorf("no commit block for partition %d", partition)
		}
		if block.Err != sarama.ErrNoError {
			return nil, block.Err
		}
		offsets[partition] = block.Offset
	}
	return offsets, nil
}

// Poll for a pause between two asks.
func pause(ctx context.Context, what string, last error) error {
	select {
	case <-time.After(100 * time.Millisecond):
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting for %s: %v", what, last)
	}
}

// The chaos group's commits once they add up to `want`: every record so
// far read and committed.
func commits(ctx context.Context, bootstrap, topic string, want int64) (map[int32]int64, error) {
	for {
		offsets, err := committed(bootstrap, topic)
		if err == nil {
			sum := int64(0)
			for _, offset := range offsets {
				sum += offset
			}
			if sum == want {
				return offsets, nil
			}
			err = fmt.Errorf("commits %v", offsets)
		}
		if err := pause(ctx, "the commits", err); err != nil {
			return nil, err
		}
	}
}

// Wait until the chaos group's coordinator answers, from another address
// than `gone` unless that is empty, and check its commits are `before`.
// A gateway that lost the group answers from memory until it notices.
func kept(ctx context.Context, bootstrap, topic string, before map[int32]int64, gone string) error {
	for {
		address, err := coordinator(bootstrap)
		if err == nil && address == gone {
			err = fmt.Errorf("the coordinator is still %s", gone)
		}
		var offsets map[int32]int64
		if err == nil {
			offsets, err = committed(bootstrap, topic)
		}
		if err == nil {
			if !maps.Equal(offsets, before) {
				return fmt.Errorf("the commits went from %v to %v", before, offsets)
			}
			return nil
		}
		if err := pause(ctx, "the coordinator", err); err != nil {
			return err
		}
	}
}

// The address of the gateway coordinating the chaos group.
func coordinator(bootstrap string) (string, error) {
	client, err := sarama.NewClient([]string{bootstrap}, sarama.NewConfig())
	if err != nil {
		return "", err
	}
	defer client.Close()
	broker, err := client.Coordinator(chaosGroup)
	if err != nil {
		return "", err
	}
	return broker.Addr(), nil
}

func groupChaos(ctx context.Context, bootstrap, topic string, count int, moves bool) error {
	t := &tally{seen: map[int]int{}, changed: make(chan struct{}, 1)}
	first, err := t.start(bootstrap, topic)
	if err != nil {
		return err
	}
	second, err := t.start(bootstrap, topic)
	if err != nil {
		return err
	}
	defer func() {
		for _, one := range t.members {
			_ = one.command.Process.Kill()
		}
	}()
	err = t.until(ctx, "both members assigned", func() bool { return first.assigned > 0 && second.assigned > 0 })
	if err != nil {
		return err
	}
	if err := chaosProduce(ctx, bootstrap, topic, 0, count); err != nil {
		return fmt.Errorf("produce: %w", err)
	}
	if err := t.until(ctx, "the first records", t.complete(count)); err != nil {
		return err
	}
	if first.read == 0 || second.read == 0 {
		return fmt.Errorf("one member read nothing: %d and %d", first.read, second.read)
	}
	// The killed member's partitions move once its session expires.
	killed := time.Now()
	if err := first.command.Process.Signal(syscall.SIGKILL); err != nil {
		return err
	}
	<-first.done
	if err := chaosProduce(ctx, bootstrap, topic, count, count); err != nil {
		return fmt.Errorf("produce after the kill: %w", err)
	}
	if err := t.until(ctx, "records after the kill", t.complete(2*count)); err != nil {
		return err
	}
	moved := time.Since(killed)
	before, err := commits(ctx, bootstrap, topic, int64(2*count))
	if err != nil {
		return err
	}
	address, err := coordinator(bootstrap)
	if err != nil {
		return fmt.Errorf("coordinator: %w", err)
	}
	steady := startSteady(ctx, bootstrap, topic+"-steady")
	// Records in flight when the takeover begins.
	if err := steady.past(ctx, 200); err != nil {
		return err
	}
	fmt.Printf("takeover %s\n", address)
	if _, err := bufio.NewReader(os.Stdin).ReadString('\n'); err != nil {
		return fmt.Errorf("no stop answer: %w", err)
	}
	stopped := time.Now()
	gone := ""
	if moves {
		gone = address
	}
	if err := kept(ctx, bootstrap, topic, before, gone); err != nil {
		return err
	}
	answered := time.Since(stopped)
	if err := chaosProduce(ctx, bootstrap, topic, 2*count, count); err != nil {
		return fmt.Errorf("produce after the stop: %w", err)
	}
	if err := t.until(ctx, "records after the stop", t.complete(3*count)); err != nil {
		return err
	}
	resumed := time.Since(stopped)
	// Records confirmed after the takeover too.
	if err := steady.past(ctx, steady.confirmed()+200); err != nil {
		return err
	}
	produced, err := steady.stop()
	if err != nil {
		return fmt.Errorf("steady producer: %w", err)
	}
	after, err := coordinator(bootstrap)
	if err != nil {
		return fmt.Errorf("coordinator after the stop: %w", err)
	}
	if moves && after == address {
		return fmt.Errorf("the coordinator stayed at %s", address)
	}
	if !moves && after != address {
		return fmt.Errorf("the coordinator moved from %s to %s", address, after)
	}
	if err := leave(second); err != nil {
		return fmt.Errorf("second member: %w", err)
	}
	// Without the commits, the fresh member reads everything again.
	third, err := t.start(bootstrap, topic)
	if err != nil {
		return err
	}
	if err := t.until(ctx, "a fresh member assigned", func() bool { return third.assigned > 0 }); err != nil {
		return err
	}
	if err := chaosProduce(ctx, bootstrap, topic, 3*count, count); err != nil {
		return fmt.Errorf("produce for the fresh member: %w", err)
	}
	if err := t.until(ctx, "records for the fresh member", t.complete(4*count)); err != nil {
		return err
	}
	if err := leave(third); err != nil {
		return fmt.Errorf("fresh member: %w", err)
	}
	twice := 0
	for _, times := range t.seen {
		twice += times - 1
	}
	if twice > count {
		return fmt.Errorf("%d records read twice", twice)
	}
	if err := onceInLog(ctx, bootstrap, topic+"-steady", produced); err != nil {
		return err
	}
	fmt.Printf("ok chaos read=%d twice=%d steady=%d kill_moved_ms=%d stop_answered_ms=%d stop_resumed_ms=%d\n",
		4*count, twice, produced, moved.Milliseconds(), answered.Milliseconds(), resumed.Milliseconds())
	return nil
}

// One idempotent producer writing small batches of keyed records until
// stopped.
type steady struct {
	lock  sync.Mutex
	count int
	err   error
	quit  chan struct{}
	done  chan struct{}
}

func startSteady(ctx context.Context, bootstrap, topic string) *steady {
	s := &steady{quit: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		producer, err := kgo.NewClient(
			kgo.SeedBrokers(bootstrap),
			kgo.DefaultProduceTopic(topic),
			kgo.RequiredAcks(kgo.AllISRAcks()),
		)
		if err != nil {
			s.fail(err)
			return
		}
		defer producer.Close()
		for n := 0; ; n += 20 {
			// Paced, so the topic's deduplication window holds them.
			select {
			case <-s.quit:
				return
			case <-time.After(10 * time.Millisecond):
			}
			records := make([]*kgo.Record, 0, 20)
			for i := n; i < n+20; i++ {
				records = append(records, &kgo.Record{
					Key:     []byte(strconv.Itoa(i)),
					Value:   []byte("steady-" + strconv.Itoa(i)),
					Headers: []kgo.RecordHeader{{Key: "chaos", Value: []byte(strconv.Itoa(i))}},
				})
			}
			if err := producer.ProduceSync(ctx, records...).FirstErr(); err != nil {
				s.fail(err)
				return
			}
			s.lock.Lock()
			s.count += len(records)
			s.lock.Unlock()
		}
	}()
	return s
}

func (s *steady) fail(err error) {
	s.lock.Lock()
	s.err = err
	s.lock.Unlock()
}

func (s *steady) confirmed() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.count
}

// Wait until at least `want` records are confirmed.
func (s *steady) past(ctx context.Context, want int) error {
	for {
		s.lock.Lock()
		count, err := s.count, s.err
		s.lock.Unlock()
		if err != nil {
			return fmt.Errorf("steady producer: %w", err)
		}
		if count >= want {
			return nil
		}
		if err := pause(ctx, "steady records", nil); err != nil {
			return err
		}
	}
}

// Stop producing; the number of records confirmed.
func (s *steady) stop() (int, error) {
	close(s.quit)
	<-s.done
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.count, s.err
}

// Read the whole topic without a group: its first `count` records must
// each be there exactly once.
func onceInLog(ctx context.Context, bootstrap, topic string, count int) error {
	reader, err := kgo.NewClient(
		kgo.SeedBrokers(bootstrap),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return err
	}
	defer reader.Close()
	stored := map[int]int{}
	missing := count
	quiet := time.Now()
	for {
		polled, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		fetches := reader.PollFetches(polled)
		cancel()
		fetches.EachRecord(func(read *kgo.Record) {
			for _, header := range read.Headers {
				if header.Key != "chaos" {
					continue
				}
				n, err := strconv.Atoi(string(header.Value))
				if err != nil {
					continue
				}
				stored[n]++
				if stored[n] == 1 && n < count {
					missing--
				}
				quiet = time.Now()
			}
		})
		// A duplicate lands beside its first copy: once all are read,
		// a quiet second finds any.
		if missing == 0 && time.Since(quiet) > time.Second {
			break
		}
		if ctx.Err() != nil {
			return fmt.Errorf("the log read: %d records missing", missing)
		}
	}
	for n, times := range stored {
		if times > 1 {
			return fmt.Errorf("record %d stored %d times", n, times)
		}
	}
	return nil
}

// Close a member's stdin and wait for it to leave the group.
func leave(one *running) error {
	_ = one.stdin.Close()
	<-one.done
	return one.command.Wait()
}
