package com.conduktor.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Service;

@Service
public class KafkaTestConsumerManager {
    private static final int MAX_BUFFERED_EVENTS = 200;
    private final KafkaConnectionManager connections;
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final Map<String, TestConsumerSession> sessions = new ConcurrentHashMap<>();

    KafkaTestConsumerManager(KafkaConnectionManager connections) {
        this.connections = connections;
    }

    Map<String, Object> start(String topic, boolean fromBeginning) {
        if (topic == null || topic.isBlank()) throw new IllegalArgumentException("Topic name is required");
        String sessionId = UUID.randomUUID().toString();
        String groupId = "conduktor-test-" + sessionId.substring(0, 8);
        var properties = connections.consumerProperties();
        properties.put("group.id", groupId);
        properties.put("enable.auto.commit", "true");
        properties.put("auto.commit.interval.ms", "1000");
        properties.put("auto.offset.reset", fromBeginning ? "earliest" : "latest");
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties);
        TestConsumerSession session = new TestConsumerSession(sessionId, topic, groupId, consumer);
        sessions.put(sessionId, session);
        session.future = executor.submit(() -> consume(session));
        return Map.of("sessionId", sessionId, "topic", topic, "groupId", groupId, "fromBeginning", fromBeginning, "running", true);
    }

    List<Map<String, Object>> events(String sessionId) {
        TestConsumerSession session = requireSession(sessionId);
        return new ArrayList<>(session.events);
    }

    Map<String, Object> stop(String sessionId) {
        TestConsumerSession session = sessions.remove(sessionId);
        if (session == null) return Map.of("sessionId", sessionId, "running", false);
        session.consumer.wakeup();
        return Map.of("sessionId", sessionId, "running", false);
    }

    private void consume(TestConsumerSession session) {
        try (session.consumer) {
            session.consumer.subscribe(List.of(session.topic));
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = session.consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    session.events.addLast(recordMap(record));
                    while (session.events.size() > MAX_BUFFERED_EVENTS) session.events.pollFirst();
                }
            }
        } catch (WakeupException ignored) {
            // Normal stop signal.
        } catch (Exception exception) {
            session.error = exception.getMessage();
        } finally {
            sessions.remove(session.id);
        }
    }

    private TestConsumerSession requireSession(String sessionId) {
        TestConsumerSession session = sessions.get(sessionId);
        if (session == null) throw new IllegalArgumentException("Test consumer session is not running");
        return session;
    }

    private static Map<String, Object> recordMap(ConsumerRecord<String, String> record) {
        List<Map<String, String>> headers = new ArrayList<>();
        record.headers().forEach(header -> headers.add(Map.of("key", header.key(), "value", header.value() == null ? "" : new String(header.value(), StandardCharsets.UTF_8))));
        return Map.of("topic", record.topic(), "partition", record.partition(), "offset", record.offset(), "timestamp", record.timestamp(),
            "key", record.key() == null ? "" : record.key(), "value", record.value(), "headers", headers);
    }

    @PreDestroy
    void shutdown() {
        sessions.keySet().forEach(this::stop);
        executor.shutdownNow();
    }

    private static final class TestConsumerSession {
        private final String id;
        private final String topic;
        private final String groupId;
        private final KafkaConsumer<String, String> consumer;
        private final ConcurrentLinkedDeque<Map<String, Object>> events = new ConcurrentLinkedDeque<>();
        private volatile Future<?> future;
        private volatile String error;

        private TestConsumerSession(String id, String topic, String groupId, KafkaConsumer<String, String> consumer) {
            this.id = id;
            this.topic = topic;
            this.groupId = groupId;
            this.consumer = consumer;
        }
    }
}
