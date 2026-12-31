import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * Produces checked records through the Kafka gateway, then reads every
 * partition back from its start without a consumer group. Then two members
 * of a consumer group read them in turn: the second resumes where the first
 * committed, and the admin client sees the group's offsets. Last, a
 * transactional producer aborts and commits.
 *
 * <p>Usage: {@code Clients.java java BOOTSTRAP TOPIC COUNT CODECS}. CODECS
 * is a comma list (none, gzip, snappy, lz4, zstd); each codec produces COUNT
 * records of its own numbers. A header names the client, so several runs share a
 * topic: each checks only its own records.
 */
public class Clients {
    static final Duration DEADLINE = Duration.ofSeconds(120);

    public static void main(String[] args) throws Exception {
        if (args.length != 5 || !args[0].equals("java")) {
            System.err.println("usage: Clients.java java BOOTSTRAP TOPIC COUNT CODECS");
            System.exit(2);
        }
        String bootstrap = args[1];
        String topic = args[2];
        int count = Integer.parseInt(args[3]);
        String[] codecs = args[4].split(",");
        long deadline = System.nanoTime() + DEADLINE.toNanos();
        for (int index = 0; index < codecs.length; index++) {
            produce(bootstrap, topic, codecs[index], index * count, count);
        }
        consume(bootstrap, topic, count * codecs.length, deadline);
        int total = count * codecs.length;
        groups(bootstrap, topic, total, deadline);
        transactions(bootstrap, topic, deadline);
        System.out.println("ok java produced=" + total + " consumed=" + total
            + " groups=ok transactions=ok");
    }

    static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /** The key of record n. Every fifth record has none. */
    static byte[] key(int n) {
        return n % 5 == 0 ? null : bytes("key-" + n);
    }

    static byte[] value(int n) {
        return bytes("value-" + n);
    }

    /**
     * What every client is given. With OZZY_TEST_KAFKA_USER set, it signs in over TLS and trusts the
     * certificate in the file OZZY_TEST_KAFKA_CA.
     */
    static Properties config(String bootstrap) {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        String user = System.getenv("OZZY_TEST_KAFKA_USER");
        if (user != null) {
            String login = "org.apache.kafka.common.security.scram.ScramLoginModule required"
                    + " username=\"" + user + "\""
                    + " password=\"" + System.getenv("OZZY_TEST_KAFKA_PASSWORD") + "\";";
            props.put("security.protocol", "SASL_SSL");
            props.put("ssl.truststore.type", "PEM");
            props.put("ssl.truststore.location", System.getenv("OZZY_TEST_KAFKA_CA"));
            props.put("sasl.mechanism", "SCRAM-SHA-256");
            props.put("sasl.jaas.config", login);
        }
        return props;
    }

    static void produce(String bootstrap, String topic, String codec, int from, int count)
            throws Exception {
        Properties props = config(bootstrap);
        props.put("key.serializer", ByteArraySerializer.class.getName());
        props.put("value.serializer", ByteArraySerializer.class.getName());
        props.put("acks", "all");
        props.put("compression.type", codec);
        props.put("linger.ms", "5");
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props)) {
            List<Future<RecordMetadata>> sent = new ArrayList<>();
            for (int n = from; n < from + count; n++) {
                ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(topic, key(n), value(n));
                record.headers().add("client", bytes("java"));
                record.headers().add("n", bytes(Integer.toString(n)));
                sent.add(producer.send(record));
            }
            for (Future<RecordMetadata> future : sent) {
                if (!future.get(60, TimeUnit.SECONDS).hasOffset()) {
                    throw new IllegalStateException("produce " + codec + ": no offset");
                }
            }
        }
    }

    static void consume(String bootstrap, String topic, int want, long deadline) {
        Properties props = config(bootstrap);
        props.put("key.deserializer", ByteArrayDeserializer.class.getName());
        props.put("value.deserializer", ByteArrayDeserializer.class.getName());
        props.put("enable.auto.commit", "false");
        props.put("auto.offset.reset", "earliest");
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = new ArrayList<>();
            for (PartitionInfo info : consumer.partitionsFor(topic)) {
                partitions.add(new TopicPartition(topic, info.partition()));
            }
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<Integer, Long> next = new HashMap<>();
            Set<Integer> seen = new HashSet<>();
            while (seen.size() < want) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("read " + seen.size() + " of " + want + " records");
                }
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(500))) {
                    check(record, want, next, seen);
                }
            }
        }
    }

    static KafkaConsumer<byte[], byte[]> member(String bootstrap, String group) {
        Properties props = config(bootstrap);
        props.put("key.deserializer", ByteArrayDeserializer.class.getName());
        props.put("value.deserializer", ByteArrayDeserializer.class.getName());
        props.put("group.id", group);
        props.put("enable.auto.commit", "false");
        props.put("auto.offset.reset", "earliest");
        return new KafkaConsumer<>(props);
    }

    /**
     * One member reads half the records and commits; a second resumes at the
     * commit and reads the rest. A record read twice fails, so does a commit
     * that the gateway or the admin client sees differently.
     */
    static void groups(String bootstrap, String topic, int want, long deadline) throws Exception {
        String group = "group-java";
        Set<Integer> seen = new HashSet<>();
        Map<Integer, Long> next = new HashMap<>();
        try (KafkaConsumer<byte[], byte[]> first = member(bootstrap, group)) {
            first.subscribe(List.of(topic));
            read(first, want / 2, want, next, seen, deadline);
            first.commitSync();
        }
        // `next` stays: the second member starts where the first committed.
        Map<TopicPartition, Long> end = new HashMap<>();
        try (KafkaConsumer<byte[], byte[]> second = member(bootstrap, group)) {
            second.subscribe(List.of(topic));
            read(second, want, want, next, seen, deadline);
            second.commitSync();
            for (TopicPartition partition : second.assignment()) {
                end.put(partition, second.position(partition));
            }
            Map<TopicPartition, OffsetAndMetadata> stored = second.committed(second.assignment());
            for (TopicPartition partition : second.assignment()) {
                if (stored.get(partition).offset() != end.get(partition)) {
                    throw new IllegalStateException("committed " + stored.get(partition) + " at " + partition);
                }
            }
        }
        Properties props = config(bootstrap);
        try (Admin admin = Admin.create(props)) {
            boolean listed = false;
            for (GroupListing listing : admin.listGroups().all().get(30, TimeUnit.SECONDS)) {
                listed |= listing.groupId().equals(group);
            }
            if (!listed) {
                throw new IllegalStateException("group not listed");
            }
            GroupState state = admin.describeConsumerGroups(List.of(group)).describedGroups()
                .get(group).get(30, TimeUnit.SECONDS).groupState();
            if (state != GroupState.EMPTY) {
                throw new IllegalStateException("group is " + state + " after its members left");
            }
            Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets(group)
                .partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS);
            for (Map.Entry<TopicPartition, Long> partition : end.entrySet()) {
                OffsetAndMetadata stored = offsets.get(partition.getKey());
                if (stored == null || stored.offset() != partition.getValue()) {
                    throw new IllegalStateException("admin sees " + offsets + " not " + end);
                }
            }
            checkLag(admin, offsets);
            deleteGroup(admin, group, end.keySet().iterator().next(), end.size());
            checkConfigs(admin, topic);
            checkCluster(admin);
            checkTopics(admin);
        }
    }

    static final int ROUNDS = 3;
    static final int IN_ROUND = 300;

    static KafkaProducer<byte[], byte[]> transactional(String bootstrap, String id) {
        Properties props = config(bootstrap);
        props.put("key.serializer", ByteArraySerializer.class.getName());
        props.put("value.serializer", ByteArraySerializer.class.getName());
        props.put("transactional.id", id);
        KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props);
        producer.initTransactions();
        return producer;
    }

    static void send(KafkaProducer<byte[], byte[]> producer, String topic, String what) {
        for (int n = 0; n < IN_ROUND; n++) {
            producer.send(new ProducerRecord<>(topic, n % 2, null, bytes(what + n)));
        }
    }

    /**
     * Records of an aborted transaction never show, those of committed ones once and in order, and
     * the offsets committed with them count. A second producer with the ID fences the first.
     */
    static void transactions(String bootstrap, String source, long deadline) throws Exception {
        String topic = "java-transactions";
        String group = "group-java-transactions";
        TopicPartition read = new TopicPartition(source, 0);
        try (Admin admin = Admin.create(config(bootstrap));
                KafkaConsumer<byte[], byte[]> member = member(bootstrap, group)) {
            admin.createTopics(List.of(new NewTopic(topic, Optional.of(2), Optional.empty()))).all()
                .get(30, TimeUnit.SECONDS);
            awaitListed(admin, topic, true);
            awaitPartitions(admin, topic, 2);
            KafkaProducer<byte[], byte[]> first = transactional(bootstrap, group);
            first.beginTransaction();
            send(first, topic, "aborted-");
            first.flush();
            first.abortTransaction();
            for (int round = 0; round < ROUNDS; round++) {
                first.beginTransaction();
                send(first, topic, round + "-");
                first.sendOffsetsToTransaction(
                    Map.of(read, new OffsetAndMetadata(round + 1)), member.groupMetadata());
                first.commitTransaction();
            }
            checkCommitted(bootstrap, topic, deadline);
            long stored = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                .get(30, TimeUnit.SECONDS).get(read).offset();
            if (stored != ROUNDS) {
                throw new IllegalStateException("committed offset " + stored);
            }
            first.beginTransaction();
            send(first, topic, "fenced-");
            first.flush();
            KafkaProducer<byte[], byte[]> second = transactional(bootstrap, group);
            try {
                first.commitTransaction();
                throw new IllegalStateException("a fenced producer committed");
            } catch (ProducerFencedException | InvalidProducerEpochException fenced) {
                first.close(Duration.ZERO);
            }
            second.beginTransaction();
            second.commitTransaction();
            second.close();
            checkCommitted(bootstrap, topic, deadline);
            admin.deleteConsumerGroups(List.of(group)).all().get(30, TimeUnit.SECONDS);
            admin.deleteTopics(List.of(topic)).all().get(30, TimeUnit.SECONDS);
            awaitListed(admin, topic, false);
        }
    }

    /** Read all of the topic: each partition has the committed records in order, and nothing else. */
    static void checkCommitted(String bootstrap, String topic, long deadline) {
        Properties props = config(bootstrap);
        props.put("key.deserializer", ByteArrayDeserializer.class.getName());
        props.put("value.deserializer", ByteArrayDeserializer.class.getName());
        props.put("isolation.level", "read_committed");
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            for (int number = 0; number < 2; number++) {
                TopicPartition partition = new TopicPartition(topic, number);
                consumer.assign(List.of(partition));
                consumer.seekToBeginning(List.of(partition));
                List<String> found = new ArrayList<>();
                long end = consumer.endOffsets(List.of(partition)).get(partition);
                while (consumer.position(partition) < end && System.nanoTime() < deadline) {
                    for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(500))) {
                        found.add(new String(record.value(), StandardCharsets.UTF_8));
                    }
                }
                List<String> wanted = new ArrayList<>();
                for (int round = 0; round < ROUNDS; round++) {
                    for (int n = number; n < IN_ROUND; n += 2) {
                        wanted.add(round + "-" + n);
                    }
                }
                if (!found.equals(wanted)) {
                    throw new IllegalStateException(topic + " " + number + ": " + found);
                }
            }
        }
    }

    /** Create a topic, find it listed and described, change its retention, and delete it. */
    static void checkTopics(Admin admin) throws Exception {
        String name = "java-made";
        NewTopic topic = new NewTopic(name, Optional.of(2), Optional.empty())
            .configs(Map.of("retention.ms", "60000"));
        CreateTopicsResult created = admin.createTopics(List.of(topic));
        created.all().get(30, TimeUnit.SECONDS);
        int partitions = created.numPartitions(name).get();
        Uuid id = created.topicId(name).get();
        String retention = created.config(name).get().get("retention.ms").value();
        if (partitions != 2 || Uuid.ZERO_UUID.equals(id) || !retention.equals("60000")) {
            throw new IllegalStateException("created " + partitions + " " + id + " " + retention);
        }
        try {
            admin.createTopics(List.of(topic)).all().get(30, TimeUnit.SECONDS);
            throw new IllegalStateException("created twice");
        } catch (ExecutionException failed) {
            if (!(failed.getCause() instanceof TopicExistsException)) {
                throw failed;
            }
        }
        awaitListed(admin, name, true);
        awaitPartitions(admin, name, 2);
        changeRetention(admin, name);
        admin.createPartitions(Map.of(name, NewPartitions.increaseTo(4))).all()
            .get(30, TimeUnit.SECONDS);
        awaitPartitions(admin, name, 4);
        admin.deleteTopics(List.of(name)).all().get(30, TimeUnit.SECONDS);
        awaitListed(admin, name, false);
    }

    /** Wait until any gateway describes a topic with this many partitions. */
    static void awaitPartitions(Admin admin, String name, int wanted) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (true) {
            TopicDescription described = admin.describeTopics(List.of(name)).allTopicNames()
                .get(30, TimeUnit.SECONDS).get(name);
            if (described.partitions().size() == wanted) {
                return;
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("described " + described);
            }
            Thread.sleep(20);
        }
    }

    /** Change a created topic's retention, and wait until any gateway tells so. */
    static void changeRetention(Admin admin, String topic) throws Exception {
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        AlterConfigOp change = new AlterConfigOp(
            new ConfigEntry("retention.ms", "120000"), AlterConfigOp.OpType.SET);
        admin.incrementalAlterConfigs(Map.of(resource, List.of(change))).all()
            .get(30, TimeUnit.SECONDS);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (true) {
            ConfigEntry told = admin.describeConfigs(List.of(resource)).all()
                .get(30, TimeUnit.SECONDS).get(resource).get("retention.ms");
            if (told.value().equals("120000") && !told.isReadOnly()) {
                return;
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("retention told: " + told);
            }
            Thread.sleep(20);
        }
    }

    /**
     * Wait until a listing has the topic, or no longer has it. The gateway that takes a change
     * answers once its own broker applied it. Any gateway answers a listing, and the brokers beside
     * the others follow.
     */
    static void awaitListed(Admin admin, String name, boolean wanted) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (admin.listTopics().names().get(30, TimeUnit.SECONDS).contains(name) != wanted) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException(name + " listed: " + !wanted);
            }
            Thread.sleep(20);
        }
    }

    /** Check that the cluster has an ID, gateways, and one of them as controller. */
    static void checkCluster(Admin admin) throws Exception {
        DescribeClusterResult cluster = admin.describeCluster();
        String id = cluster.clusterId().get(30, TimeUnit.SECONDS);
        Collection<Node> nodes = cluster.nodes().get(30, TimeUnit.SECONDS);
        Node controller = cluster.controller().get(30, TimeUnit.SECONDS);
        if (id == null || id.isEmpty() || nodes.isEmpty() || !nodes.contains(controller)) {
            throw new IllegalStateException("cluster " + id + " " + nodes + " " + controller);
        }
    }

    /**
     * Check the group's lag as monitoring tools work it out: the latest
     * offsets from the admin client less the commits. The group read the
     * topic to its end, so none is left.
     */
    static void checkLag(Admin admin, Map<TopicPartition, OffsetAndMetadata> committed)
            throws Exception {
        Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
        for (TopicPartition partition : committed.keySet()) {
            latest.put(partition, OffsetSpec.latest());
        }
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends =
            admin.listOffsets(latest).all().get(30, TimeUnit.SECONDS);
        for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committed.entrySet()) {
            long lag = ends.get(entry.getKey()).offset() - entry.getValue().offset();
            if (lag != 0) {
                throw new IllegalStateException("lag " + lag + " at " + entry.getKey());
            }
        }
    }

    /** Check what the gateway tells of the topic's configs. */
    static void checkConfigs(Admin admin, String topic) throws Exception {
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        Config config = admin.describeConfigs(List.of(resource)).all()
            .get(30, TimeUnit.SECONDS).get(resource);
        ConfigEntry policy = config.get("cleanup.policy");
        ConfigEntry segment = config.get("segment.bytes");
        if (policy == null || !policy.value().equals("delete")
                || segment == null || Long.parseLong(segment.value()) <= 0) {
            throw new IllegalStateException("topic configs " + config);
        }
    }

    /** Delete one offset of the group, then the group. */
    static void deleteGroup(Admin admin, String group, TopicPartition first, int stored)
            throws Exception {
        admin.deleteConsumerGroupOffsets(group, Set.of(first)).all().get(30, TimeUnit.SECONDS);
        Map<TopicPartition, OffsetAndMetadata> left = admin.listConsumerGroupOffsets(group)
            .partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS);
        if (left.containsKey(first) || left.size() != stored - 1) {
            throw new IllegalStateException("after deleting " + first + ": " + left);
        }
        admin.deleteConsumerGroups(List.of(group)).all().get(30, TimeUnit.SECONDS);
        for (GroupListing listing : admin.listGroups().all().get(30, TimeUnit.SECONDS)) {
            if (listing.groupId().equals(group)) {
                throw new IllegalStateException("group listed after its deletion");
            }
        }
    }

    /** Poll until {@code until} of this client's records are seen. */
    static void read(
            KafkaConsumer<byte[], byte[]> consumer, int until, int want, Map<Integer, Long> next,
            Set<Integer> seen, long deadline) {
        while (seen.size() < until) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("group read " + seen.size() + " of " + until + " records");
            }
            for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(500))) {
                check(record, want, next, seen);
            }
        }
    }

    static String header(ConsumerRecord<byte[], byte[]> record, String key) {
        Header header = record.headers().lastHeader(key);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    static void check(
            ConsumerRecord<byte[], byte[]> record, int want, Map<Integer, Long> next, Set<Integer> seen) {
        if (record.offset() < next.getOrDefault(record.partition(), 0L)) {
            throw new IllegalStateException("partition " + record.partition()
                + " went back to offset " + record.offset());
        }
        next.put(record.partition(), record.offset() + 1);
        if (!"java".equals(header(record, "client"))) {
            return;
        }
        int n = Integer.parseInt(header(record, "n"));
        if (n < 0 || n >= want) {
            throw new IllegalStateException("bad n " + n + " at offset " + record.offset());
        }
        if (!Objects.deepEquals(key(n), record.key()) || !Objects.deepEquals(value(n), record.value())) {
            throw new IllegalStateException("record " + n + " differs: " + record);
        }
        if (record.timestamp() <= 0) {
            throw new IllegalStateException("record " + n + " has no timestamp");
        }
        if (!seen.add(n)) {
            throw new IllegalStateException("record " + n + " twice");
        }
    }
}
