package com.conduktor.kafka;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.PartitionInfo;
import org.springframework.stereotype.Service;

@Service
public class KafkaMonitoringService {
    private static final long TIMEOUT_SECONDS = 5;
    private final KafkaConnectionManager connections;
    private final ObjectMapper objectMapper;

    KafkaMonitoringService(KafkaConnectionManager connections, ObjectMapper objectMapper) {
        this.connections = connections;
        this.objectMapper = objectMapper;
    }

    Map<String, Object> health() throws Exception {
        var cluster = client().describeCluster();
        String clusterId = cluster.clusterId().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        Collection<Node> nodes = cluster.nodes().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        return mapOf("status", "UP", "clusterId", clusterId, "brokers", nodes.size(), "checkedAt", Instant.now().toString());
    }

    Map<String, Object> overview() throws Exception {
        var cluster = client().describeCluster();
        String clusterId = cluster.clusterId().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        Collection<Node> nodes = cluster.nodes().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        Map<String, TopicDescription> descriptions = topicDescriptions();
        List<Map<String, Object>> brokers = nodes.stream().sorted(Comparator.comparingInt(Node::id)).map(node -> mapOf(
            "id", node.id(), "host", node.host(), "port", node.port(), "rack", node.rack() == null ? "" : node.rack(), "status", "UP"
        )).toList();
        int partitions = descriptions.values().stream().mapToInt(topic -> topic.partitions().size()).sum();
        int underReplicated = descriptions.values().stream().flatMap(topic -> topic.partitions().stream())
            .mapToInt(partition -> partition.isr().size() < partition.replicas().size() ? 1 : 0).sum();
        int consumerGroups = client().listConsumerGroups().all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).size();
        return mapOf("status", "UP", "clusterId", clusterId, "controllerId", cluster.controller().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).id(),
            "brokers", brokers, "topicCount", descriptions.size(), "partitionCount", partitions,
            "underReplicatedPartitions", underReplicated, "consumerGroupCount", consumerGroups, "checkedAt", Instant.now().toString());
    }

    List<Map<String, Object>> accessControl() throws Exception {
        return client().describeAcls(AclBindingFilter.ANY).values().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).stream().map(binding -> mapOf(
            "resourceType", binding.pattern().resourceType().name(),
            "resourceName", binding.pattern().name(),
            "patternType", binding.pattern().patternType().name(),
            "principal", binding.entry().principal(),
            "host", binding.entry().host(),
            "operation", binding.entry().operation().name(),
            "permission", binding.entry().permissionType().name()
        )).toList();
    }

    List<Map<String, Object>> brokerConfigs() throws Exception {
        Collection<Node> nodes = client().describeCluster().nodes().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        List<ConfigResource> resources = nodes.stream().map(node -> new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(node.id()))).toList();
        Map<ConfigResource, Config> configs = client().describeConfigs(resources).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        List<Map<String, Object>> result = new ArrayList<>();
        configs.forEach((resource, config) -> config.entries().stream()
            .filter(entry -> entry.isReadOnly() || entry.isDefault() || entry.name().matches("(listeners|advertised.listeners|log.dirs|num.partitions|default.replication.factor|auto.create.topics.enable|delete.topic.enable|message.max.bytes)"))
            .forEach(entry -> result.add(mapOf("brokerId", resource.name(), "name", entry.name(), "value", redactConfig(entry)))));
        return result;
    }

    private static String redactConfig(ConfigEntry entry) {
        return entry.isSensitive() ? "[redacted]" : entry.value();
    }

    List<Map<String, Object>> topics() throws Exception {
        return topicDescriptions().entrySet().stream().sorted(Map.Entry.comparingByKey()).map(entry -> {
            TopicDescription topic = entry.getValue();
            int underReplicated = (int) topic.partitions().stream().filter(partition -> partition.isr().size() < partition.replicas().size()).count();
            return mapOf("name", entry.getKey(), "partitions", topic.partitions().size(),
                "replicationFactor", topic.partitions().isEmpty() ? 0 : topic.partitions().get(0).replicas().size(),
                "underReplicatedPartitions", underReplicated, "internal", topic.isInternal());
        }).toList();
    }

    List<Map<String, Object>> topicEvents(String topic, Integer partition, Long offset, int limit) throws Exception {
        if (topic == null || topic.isBlank()) throw new IllegalArgumentException("Topic name is required");
        int boundedLimit = Math.max(1, Math.min(limit, 500));
        List<Map<String, Object>> events = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(connections.consumerProperties())) {
            List<PartitionInfo> available = consumer.partitionsFor(topic, java.time.Duration.ofSeconds(TIMEOUT_SECONDS));
            List<TopicPartition> assignments = available.stream()
                .filter(info -> partition == null || info.partition() == partition)
                .map(info -> new TopicPartition(topic, info.partition())).toList();
            if (assignments.isEmpty()) throw new IllegalArgumentException("Topic or partition not found");
            consumer.assign(assignments);
            if (offset == null) consumer.seekToBeginning(assignments);
            else assignments.forEach(partitionRef -> consumer.seek(partitionRef, Math.max(0, offset)));
            ConsumerRecords<String, String> records = consumer.poll(java.time.Duration.ofMillis(900));
            for (ConsumerRecord<String, String> record : records) {
                events.add(recordMap(record, acknowledgementState(record.topic(), record.partition(), record.offset())));
                if (events.size() >= boundedLimit) break;
            }
        }
        return events;
    }

    List<Map<String, Object>> consumerGroups() throws Exception {
        Collection<ConsumerGroupListing> listings = client().listConsumerGroups().all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        return listings.stream().sorted(Comparator.comparing(ConsumerGroupListing::groupId)).map(listing -> {
            try {
                ConsumerGroupDescription description = client().describeConsumerGroups(List.of(listing.groupId())).describedGroups().get(listing.groupId()).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                Map<String, Object> lag = groupLag(listing.groupId());
                List<Map<String, Object>> memberDetails = description.members().stream().map(member -> mapOf(
                    "consumerId", member.consumerId(),
                    "clientId", member.clientId(),
                    "host", member.host(),
                    "assignedPartitions", member.assignment().topicPartitions().stream()
                        .map(partition -> mapOf("topic", partition.topic(), "partition", partition.partition())).toList()
                )).toList();
                return mapOf("groupId", listing.groupId(), "isSimpleConsumerGroup", listing.isSimpleConsumerGroup(), "state", description.state().toString(),
                    "members", description.members().size(), "coordinator", description.coordinator() == null ? null : description.coordinator().id(),
                    "totalLag", lag.get("totalLag"), "partitions", lag.get("partitions"), "memberDetails", memberDetails);
            } catch (Exception exception) {
                return mapOf("groupId", listing.groupId(), "state", "UNKNOWN", "members", 0, "totalLag", 0L, "partitions", List.of(), "memberDetails", List.of(), "error", message(exception));
            }
        }).toList();
    }

    Map<String, Object> groupLag(String groupId) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> committed = client().listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (committed.isEmpty()) return mapOf("groupId", groupId, "totalLag", 0L, "partitions", List.of());
        Map<TopicPartition, OffsetSpec> requests = committed.keySet().stream().collect(Collectors.toMap(partition -> partition, partition -> OffsetSpec.latest()));
        Map<TopicPartition, Long> latest = client().listOffsets(requests).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).entrySet().stream()
            .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().offset()));
        List<Map<String, Object>> partitions = new ArrayList<>();
        long totalLag = 0;
        for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committed.entrySet()) {
            long current = entry.getValue().offset();
            long end = latest.getOrDefault(entry.getKey(), current);
            long lag = Math.max(0, end - current);
            totalLag += lag;
            partitions.add(mapOf("topic", entry.getKey().topic(), "partition", entry.getKey().partition(), "currentOffset", current, "endOffset", end, "lag", lag));
        }
        partitions.sort(Comparator.comparingLong(partition -> -((Number) partition.get("lag")).longValue()));
        return mapOf("groupId", groupId, "totalLag", totalLag, "partitions", partitions);
    }

    void createTopic(String name, int partitions, short replicationFactor, Map<String, String> configs) throws Exception {
        if (name == null || name.isBlank()) throw new IllegalArgumentException("Topic name is required");
        if (partitions < 1) throw new IllegalArgumentException("Partitions must be at least 1");
        if (replicationFactor < 1) throw new IllegalArgumentException("Replication factor must be at least 1");
        int brokerCount = client().describeCluster().nodes().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).size();
        if (replicationFactor > brokerCount) throw new IllegalArgumentException("Replication factor cannot exceed the connected cluster's broker count (" + brokerCount + ")");
        NewTopic newTopic = new NewTopic(name, partitions, replicationFactor);
        if (configs != null && !configs.isEmpty()) {
            Map<String, String> validConfigs = new LinkedHashMap<>();
            configs.forEach((key, value) -> {
                if (key == null || key.isBlank()) throw new IllegalArgumentException("Topic config keys cannot be blank");
                if (value == null) throw new IllegalArgumentException("Topic config values cannot be null");
                validConfigs.put(key.trim(), value);
            });
            newTopic.configs(validConfigs);
        }
        client().createTopics(List.of(newTopic)).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    void deleteTopic(String name) throws Exception {
        client().deleteTopics(List.of(name)).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    private AdminClient client() { return connections.requireClient(); }

    private Map<String, Object> acknowledgementState(String topic, int partition, long offset) throws Exception {
        TopicPartition topicPartition = new TopicPartition(topic, partition);
        List<String> acknowledgedBy = new ArrayList<>();
        Collection<ConsumerGroupListing> groups = client().listConsumerGroups().all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        for (ConsumerGroupListing group : groups) {
            Map<TopicPartition, OffsetAndMetadata> committed = client().listConsumerGroupOffsets(group.groupId()).partitionsToOffsetAndMetadata().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            OffsetAndMetadata groupOffset = committed.get(topicPartition);
            if (groupOffset != null && groupOffset.offset() > offset) acknowledgedBy.add(group.groupId());
        }
        return mapOf("acknowledged", !acknowledgedBy.isEmpty(), "acknowledgedBy", acknowledgedBy);
    }

    private Map<String, Object> recordMap(ConsumerRecord<String, String> record, Map<String, Object> acknowledgement) {
        String status = "UNKNOWN";
        String eventType = "";
        try {
            JsonNode json = objectMapper.readTree(record.value());
            if (json != null && json.has("eventType")) eventType = json.get("eventType").asText();
            if (json != null && json.has("status")) status = json.get("status").asText().toUpperCase();
            else if (eventType.matches(".*(?i)(failed|error|rejected).*")) status = "FAILED";
            else if (eventType.matches(".*(?i)(success|created|authorized|updated|signed_in|shipped).*")) status = "SUCCESS";
        } catch (Exception ignored) {
            status = "UNSTRUCTURED";
        }
        List<Map<String, Object>> headers = new ArrayList<>();
        for (Header header : record.headers()) headers.add(mapOf("key", header.key(), "value", header.value() == null ? null : new String(header.value(), java.nio.charset.StandardCharsets.UTF_8)));
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("topic", record.topic());
        result.put("partition", record.partition());
        result.put("offset", record.offset());
        result.put("timestamp", record.timestamp());
        result.put("timestampType", record.timestampType().name());
        result.put("key", record.key());
        result.put("value", record.value());
        result.put("eventType", eventType);
        result.put("status", status);
        result.put("headers", headers);
        result.putAll(acknowledgement);
        return result;
    }

    private Map<String, TopicDescription> topicDescriptions() throws Exception {
        Set<String> names = client().listTopics(new ListTopicsOptions().listInternal(false)).names().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (names.isEmpty()) return Collections.emptyMap();
        DescribeTopicsResult result = client().describeTopics(names);
        return result.allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    private static Map<String, Object> mapOf(Object... values) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (int index = 0; index < values.length; index += 2) result.put((String) values[index], values[index + 1]);
        return result;
    }

    static String message(Exception exception) {
        Throwable cause = exception;
        while (cause.getCause() != null && cause.getMessage() == null) cause = cause.getCause();
        return cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
    }
}
