package com.example.kafka.producer;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public final class ValidationClient {
    private static final String MIN_ISR = "min.insync.replicas";
    private static final String TOPIC_PREFIX = "health-validation-";
    private static final Duration POLL = Duration.ofMillis(250);

    private ValidationClient() {}

    public static void main(String[] args) throws Exception {
        String command = args[0];
        String bootstrap = args[1];
        String topic = args[2];
        int partition = Integer.parseInt(args[3]);
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);

        if (command.equals("load")) {
            runLoad(bootstrap, topic, partition, Long.parseLong(args[4]), Boolean.parseBoolean(args[5]));
            return;
        }
        if (command.equals("soak")) {
            requireExperimentTopic(topic);
            runSoak(bootstrap, topic, partition, Integer.parseInt(args[4]), Integer.parseInt(args[5]),
                    Integer.parseInt(args[6]), Integer.parseInt(args[7]), Integer.parseInt(args[8]));
            return;
        }
        if (command.equals("soak-marker")) {
            requireExperimentTopic(topic);
            sendSoakMarker(bootstrap, topic, partition, args[4], Integer.parseInt(args[5]));
            return;
        }
        try (Admin admin = Admin.create(connection(bootstrap))) {
            switch (command) {
                case "create" -> {
                    requireExperimentTopic(topic);
                    int minIsr = Integer.parseInt(args[4]);
                    NewTopic experiment;
                    if (args.length > 5) {
                        int preferred = Integer.parseInt(args[5]);
                        List<Integer> replicas = List.of(preferred, (preferred + 1) % 3, (preferred + 2) % 3);
                        experiment = new NewTopic(topic, Map.of(0, replicas));
                    } else {
                        experiment = new NewTopic(topic, 1, (short) 3);
                    }
                    long retentionMs = args.length > 6 ? Long.parseLong(args[6]) : 3600000;
                    experiment.configs(Map.of(MIN_ISR, Integer.toString(minIsr), "retention.ms",
                            Long.toString(retentionMs)));
                    admin.createTopics(List.of(experiment)).all().get(6, TimeUnit.SECONDS);
                }
                case "describe" -> collectMetadata(admin, resource, partition);
                case "observe" -> {
                    AtomicBoolean running = stopOnInput();
                    try {
                        while (running.get()) {
                            long start = System.nanoTime();
                            try {
                                if (args.length > 5) {
                                    collectFromObserverBroker(topic, partition, Integer.parseInt(args[5]));
                                } else {
                                    collectMetadata(admin, resource, partition);
                                }
                            } catch (Exception failure) {
                                event("metadata_error", failure.getClass().getSimpleName());
                            }
                            long remaining = TimeUnit.MILLISECONDS.toNanos(Long.parseLong(args[4]))
                                    - (System.nanoTime() - start);
                            if (remaining > 0) {
                                TimeUnit.NANOSECONDS.sleep(remaining);
                            }
                        }
                    } finally {
                        admin.close(Duration.ofSeconds(1));
                    }
                }
                default -> throw new IllegalArgumentException("Unknown command: " + command);
            }
        }
    }

    private static Properties connection(String bootstrap) {
        Properties config = new Properties();
        config.put("bootstrap.servers", bootstrap);
        config.put("default.api.timeout.ms", "5000");
        config.put("request.timeout.ms", "2000");
        return config;
    }

    private static void requireExperimentTopic(String topic) {
        if (!topic.matches(TOPIC_PREFIX + "[a-z0-9-]+")) {
            throw new IllegalArgumentException("Topic changes require a unique experiment topic.");
        }
    }

    private static void collectMetadata(Admin admin, ConfigResource resource, int partition) throws Exception {
        long started = System.currentTimeMillis();
        var description = admin.describeTopics(List.of(resource.name())).topicNameValues().get(resource.name());
        var config = admin.describeConfigs(List.of(resource)).values().get(resource);
        var target = description.get(4, TimeUnit.SECONDS).partitions().stream()
                .filter(item -> item.partition() == partition).findFirst().orElseThrow();
        String minIsr = config.get(4, TimeUnit.SECONDS).get(MIN_ISR).value();
        String members = target.isr().stream().map(Node::idString).collect(Collectors.joining(","));
        event("partition", started, target.leader() == null ? -1 : target.leader().id(),
                members.isEmpty() ? "-" : members, minIsr, target.replicas().size());
    }

    // Read-only Kafka APIs routed to a specific healthy peer in this localhost lab.
    // The observer must remain independent of a deliberately stalled target Broker.
    private static org.apache.kafka.common.requests.AbstractResponse fetch(
            java.net.Socket socket, org.apache.kafka.common.requests.AbstractRequest request, int correlation)
            throws java.io.IOException {
        var header = new org.apache.kafka.common.requests.RequestHeader(
                request.apiKey(), request.version(), "validation-metadata", correlation);
        var payload = request.serializeWithHeader(header);
        byte[] body = new byte[payload.remaining()];
        payload.get(body);
        var output = new java.io.DataOutputStream(socket.getOutputStream());
        output.writeInt(body.length);
        output.write(body);
        output.flush();
        var input = new java.io.DataInputStream(socket.getInputStream());
        int size = input.readInt();
        if (size < 4 || size > 1048576) throw new java.io.IOException("Invalid Kafka response size");
        byte[] response = new byte[size];
        input.readFully(response);
        return org.apache.kafka.common.requests.AbstractResponse.parseResponse(java.nio.ByteBuffer.wrap(response), header);
    }

    private static void collectFromObserverBroker(String topic, int partition, int port) throws Exception {
        long start = System.currentTimeMillis();
        try (var socket = new java.net.Socket()) {
            socket.connect(new java.net.InetSocketAddress("localhost", port), 1200);
            socket.setSoTimeout(1200);
            var metadataRequest = new org.apache.kafka.common.requests.MetadataRequest.Builder(List.of(topic), false)
                    .build((short) 5);
            var metadata = (org.apache.kafka.common.requests.MetadataResponse) fetch(socket, metadataRequest, 1);
            var entry = metadata.data().topics().stream().filter(t -> topic.equals(t.name())).findFirst().orElseThrow();
            var part = entry.partitions().stream().filter(t -> t.partitionIndex() == partition).findFirst().orElseThrow();
            var resource = new org.apache.kafka.common.message.DescribeConfigsRequestData.DescribeConfigsResource()
                    .setResourceType(ConfigResource.Type.TOPIC.id()).setResourceName(topic)
                    .setConfigurationKeys(List.of(MIN_ISR));
            var request = new org.apache.kafka.common.requests.DescribeConfigsRequest(
                    new org.apache.kafka.common.message.DescribeConfigsRequestData().setResources(List.of(resource)), (short) 2);
            var config = (org.apache.kafka.common.requests.DescribeConfigsResponse) fetch(socket, request, 2);
            var result = config.data().results().stream().filter(x -> topic.equals(x.resourceName())).findFirst().orElseThrow();
            if (entry.errorCode()!=0 || part.errorCode()!=0 || result.errorCode()!=0)
                throw new java.io.IOException("Observer Broker returned a metadata error");
            String min = result.configs().stream().filter(c -> MIN_ISR.equals(c.name())).findFirst().orElseThrow().value();
            String members = part.isrNodes().stream().map(Object::toString).collect(Collectors.joining(","));
            event("partition", start, part.leaderId(), members.isEmpty() ? "-" : members, min, part.replicaNodes().size());
        }
    }

    private static void runLoad(String bootstrap, String topic, int partition, long intervalMs, boolean singleAttempt) throws Exception {
        if (intervalMs != 0 && (intervalMs < 10 || intervalMs > 5000)) {
            throw new IllegalArgumentException("Send interval must be zero (consumer only) or 10..5000 ms.");
        }
        AtomicBoolean running = stopOnInput();
        Thread consumer = new Thread(() -> consume(bootstrap, topic, partition, running), "validation-consumer");
        consumer.start();
        if (intervalMs == 0) {
            consumer.join();
            return;
        }
        Properties config = connection(bootstrap);
        config.put("client.id", "health-validation-workload");
        config.put("acks", "all");
        config.put("enable.idempotence", Boolean.toString(!singleAttempt));
        config.put("retries", singleAttempt ? "0" : "1");
        config.put("delivery.timeout.ms", "4000");
        config.put("max.block.ms", "3000");
        config.put("key.serializer", StringSerializer.class.getName());
        config.put("value.serializer", StringSerializer.class.getName());
        long interval = TimeUnit.MILLISECONDS.toNanos(intervalMs);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(config)) {
            producer.partitionsFor(topic);
            event("producer_ready");
            while (running.get()) {
                long start = System.nanoTime();
                String id = UUID.randomUUID().toString();
                String sentAt = Long.toString(System.currentTimeMillis());
                event("send", id);
                try {
                    producer.send(new ProducerRecord<>(topic, partition, id, sentAt), (metadata, failure) -> {
                        long elapsedMicros = TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - start);
                        if (failure == null) {
                            event("ack", id, elapsedMicros, metadata.offset());
                        } else {
                            event("send_error", id, elapsedMicros, failure.getClass().getSimpleName());
                        }
                    });
                } catch (RuntimeException failure) {
                    event("send_error", id, TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - start),
                            failure.getClass().getSimpleName());
                }
                long remaining = interval - (System.nanoTime() - start);
                if (remaining > 0) {
                    TimeUnit.NANOSECONDS.sleep(remaining);
                }
            }
            producer.flush();
        } finally {
            running.set(false);
            consumer.join();
        }
    }

    private static void runSoak(String bootstrap, String topic, int partition, int rate, int bytes,
                                int pendingLimit, int seconds, int tailSeconds) throws Exception {
        if (partition != 0 || rate < 1 || rate > 100_000 || bytes < 1 || bytes > 512 * 1024
                || pendingLimit < 1 || pendingLimit > 65_536 || seconds < 1 || tailSeconds < 6) {
            throw new IllegalArgumentException("Out of range soak parameters");
        }
        AtomicBoolean sending = new AtomicBoolean(true);
        AtomicBoolean consuming = new AtomicBoolean(true);
        AtomicBoolean measure = new AtomicBoolean();
        Thread control = new Thread(() -> {
            try {
                var input = new BufferedReader(new InputStreamReader(System.in));
                if ("start".equals(input.readLine())) {
                    measure.set(true);
                    input.readLine();
                }
            } catch (java.io.IOException failure) {
                event("control_error", failure.getClass().getSimpleName());
            } finally {
                sending.set(false);
            }
        }, "soak-control");
        control.setDaemon(true);
        control.start();
        Thread consumer = new Thread(() -> consume(bootstrap, topic, partition, consuming), "soak-consumer");
        consumer.start();

        Properties config = connection(bootstrap);
        config.put("client.id", "health-validation-workload");
        config.put("acks", "all");
        config.put("enable.idempotence", "true");
        config.put("retries", "1");
        config.put("delivery.timeout.ms", "4000");
        config.put("max.block.ms", "3000");
        config.put("linger.ms", "5");
        config.put("compression.type", "none");
        config.put("key.serializer", StringSerializer.class.getName());
        config.put("value.serializer", StringSerializer.class.getName());
        byte[] content = new byte[bytes];
        new Random(1).nextBytes(content);
        String value = Base64.getEncoder().encodeToString(content).substring(0, bytes);
        long interval = 1_000_000_000L / rate;
        Semaphore pending = new Semaphore(pendingLimit);
        long finish = 0;
        long next = System.nanoTime();
        boolean completed = false;
        try (var producer = new KafkaProducer<String, String>(config)) {
            producer.partitionsFor(topic);
            event("producer_ready");
            while (sending.get()) {
                long start = System.nanoTime();
                if (finish == 0 && measure.get()) {
                    event("window_start");
                    finish = start + TimeUnit.SECONDS.toNanos(seconds);
                    next = start;
                }
                if (finish != 0 && start >= finish) {
                    event("window_end");
                    completed = true;
                    break;
                }
                if (pending.tryAcquire()) {
                    String id = UUID.randomUUID().toString();
                    event("send", id);
                    try {
                        producer.send(new ProducerRecord<>(topic, partition, id, value), (metadata, failure) -> {
                            try {
                                emitOutcome(id, start, metadata, failure);
                            } finally {
                                pending.release();
                            }
                        });
                    } catch (RuntimeException failure) {
                        emitOutcome(id, start, null, failure);
                        pending.release();
                    }
                } else {
                    event("load_skipped");
                }
                next += interval;
                long remaining = next - System.nanoTime();
                if (remaining > 0) {
                    TimeUnit.NANOSECONDS.sleep(remaining);
                } else if (remaining < -interval) {
                    // Bound catch-up after the host or Kafka producer falls behind.
                    next = System.nanoTime();
                }
            }
            producer.flush();
            if (completed) {
                TimeUnit.SECONDS.sleep(tailSeconds);
                event("drain_end");
            }
        } finally {
            consuming.set(false);
            consumer.join();
        }
    }

    private static void emitOutcome(String id, long start,
                                    org.apache.kafka.clients.producer.RecordMetadata metadata, Exception failure) {
        long elapsed = TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - start);
        if (failure == null) {
            event("ack", id, elapsed, metadata.offset());
        } else {
            event("send_error", id, elapsed, failure.getClass().getSimpleName());
        }
    }

    private static void sendSoakMarker(String bootstrap, String topic, int partition, String id, int bytes)
            throws Exception {
        if (partition != 0 || !UUID.fromString(id).toString().equals(id) || bytes < 1 || bytes > 512 * 1024) {
            throw new IllegalArgumentException("Invalid soak marker");
        }
        Properties config = connection(bootstrap);
        config.put("client.id", "health-validation-workload");
        config.put("acks", "all");
        config.put("enable.idempotence", "false");
        config.put("retries", "0");
        config.put("linger.ms", "0");
        config.put("request.timeout.ms", "100000");
        config.put("delivery.timeout.ms", "105000");
        config.put("key.serializer", StringSerializer.class.getName());
        config.put("value.serializer", StringSerializer.class.getName());
        try (var producer = new KafkaProducer<String, String>(config)) {
            producer.send(new ProducerRecord<>(topic, partition, id, "x".repeat(bytes))).get(105, TimeUnit.SECONDS);
        }
    }

    private static void consume(String bootstrap, String topic, int partition, AtomicBoolean running) {
        Properties config = connection(bootstrap);
        config.put("enable.auto.commit", "false");
        config.put("key.deserializer", StringDeserializer.class.getName());
        config.put("value.deserializer", StringDeserializer.class.getName());
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config)) {
            TopicPartition target = new TopicPartition(topic, partition);
            consumer.assign(List.of(target));
            // The runner correlates deliveries by record ID, including on a reused read-only target.
            consumer.seekToEnd(List.of(target));
            consumer.position(target);
            event("consumer_ready");
            while (running.get()) {
                for (var record : consumer.poll(POLL)) {
                    event("consume", record.key(), record.offset());
                }
            }
        } catch (RuntimeException failure) {
            event("consumer_error", failure.getClass().getSimpleName());
        }
    }

    private static AtomicBoolean stopOnInput() {
        AtomicBoolean running = new AtomicBoolean(true);
        Thread control = new Thread(() -> {
            try {
                new BufferedReader(new InputStreamReader(System.in)).readLine();
            } catch (java.io.IOException failure) {
                event("control_error", failure.getClass().getSimpleName());
            } finally {
                running.set(false);
            }
        }, "validation-control");
        control.setDaemon(true);
        control.start();
        return running;
    }

    private static synchronized void event(String type, Object... fields) {
        StringBuilder line = new StringBuilder(Long.toString(System.currentTimeMillis())).append('\t').append(type);
        for (Object field : fields) {
            line.append('\t').append(field);
        }
        System.out.println(line);
    }
}
