package com.conduktor.kafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.stereotype.Service;

@Service
public class KafkaMessageService {
    private static final long TIMEOUT_SECONDS = 8;
    private final KafkaConnectionManager connections;

    KafkaMessageService(KafkaConnectionManager connections) {
        this.connections = connections;
    }

    Map<String, Object> publish(String topic, PublishRequest request) throws Exception {
        if (topic == null || topic.isBlank()) throw new IllegalArgumentException("Topic name is required");
        if (request == null || request.value() == null) throw new IllegalArgumentException("Event value is required");
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, request.key(), request.value());
        if (request.headers() != null) request.headers().forEach((key, value) -> record.headers().add(new RecordHeader(key, value == null ? null : value.getBytes(java.nio.charset.StandardCharsets.UTF_8))));
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(connections.producerProperties())) {
            RecordMetadata metadata = producer.send(record).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            producer.flush();
            Map<String, Object> response = new LinkedHashMap<>();
            response.put("status", "PUBLISHED");
            response.put("topic", metadata.topic());
            response.put("partition", metadata.partition());
            response.put("offset", metadata.offset());
            response.put("timestamp", metadata.timestamp());
            response.put("key", request.key());
            return response;
        }
    }

    record PublishRequest(String key, String value, Map<String, String> headers) {}
}
