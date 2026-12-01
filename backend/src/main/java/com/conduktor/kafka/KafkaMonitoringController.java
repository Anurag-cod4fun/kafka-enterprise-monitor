package com.conduktor.kafka;

import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.apache.kafka.common.errors.SecurityDisabledException;

@RestController
@RequestMapping("/api")
@CrossOrigin(origins = {"http://localhost:5173", "http://localhost:4173", "file://"})
public class KafkaMonitoringController {
    private final KafkaMonitoringService service;
    private final KafkaConnectionManager connections;
    private final KafkaMessageService messages;
    private final KafkaTestConsumerManager testConsumers;

    KafkaMonitoringController(KafkaMonitoringService service, KafkaConnectionManager connections, KafkaMessageService messages, KafkaTestConsumerManager testConsumers) {
        this.service = service;
        this.connections = connections;
        this.messages = messages;
        this.testConsumers = testConsumers;
    }

    @PostMapping("/connections/test")
    ResponseEntity<?> connect(@RequestBody KafkaConnectionProfile profile) {
        try {
            return ResponseEntity.ok(connections.connect(profile));
        } catch (Exception exception) {
            return error(exception);
        }
    }

    @PostMapping("/connections/disconnect")
    ResponseEntity<?> disconnect() {
        connections.disconnect();
        return ResponseEntity.ok(Map.of("connected", false));
    }

    @GetMapping("/connections/status")
    ResponseEntity<?> connectionStatus() {
        return ResponseEntity.ok(connections.status());
    }

    @GetMapping("/cluster/health")
    ResponseEntity<?> health() {
        return execute(service::health);
    }

    @GetMapping("/cluster/overview")
    ResponseEntity<?> overview() {
        return execute(service::overview);
    }

    @GetMapping("/cluster/config")
    ResponseEntity<?> clusterConfig() {
        return execute(service::brokerConfigs);
    }

    @GetMapping("/access-control")
    ResponseEntity<?> accessControl() {
        try {
            return ResponseEntity.ok(service.accessControl());
        } catch (SecurityDisabledException exception) {
            return ResponseEntity.ok(Map.of("enabled", false, "reason", "No Authorizer is configured on the broker"));
        } catch (Exception exception) {
            if (KafkaMonitoringService.message(exception).contains("SecurityDisabledException") || KafkaMonitoringService.message(exception).contains("No Authorizer is configured")) {
                return ResponseEntity.ok(Map.of("enabled", false, "reason", "No Authorizer is configured on the broker"));
            }
            return error(exception);
        }
    }

    @GetMapping("/connections/settings")
    ResponseEntity<?> connectionSettings() {
        try {
            return ResponseEntity.ok(connections.settings());
        } catch (Exception exception) {
            return error(exception);
        }
    }

    @GetMapping("/topics")
    ResponseEntity<?> topics() {
        return execute(service::topics);
    }

    @GetMapping("/topics/{topic}/events")
    ResponseEntity<?> topicEvents(@PathVariable String topic,
                                  @RequestParam(required = false) Integer partition,
                                  @RequestParam(required = false) Long offset,
                                  @RequestParam(defaultValue = "100") int limit) {
        return execute(() -> service.topicEvents(topic, partition, offset, limit));
    }

    @PostMapping("/topics/{topic}/publish")
    ResponseEntity<?> publish(@PathVariable String topic, @RequestBody KafkaMessageService.PublishRequest request) {
        return execute(() -> messages.publish(topic, request));
    }

    @PostMapping("/topics/{topic}/test-consumers")
    ResponseEntity<?> startTestConsumer(@PathVariable String topic, @RequestParam(defaultValue = "false") boolean fromBeginning) {
        try {
            return ResponseEntity.ok(testConsumers.start(topic, fromBeginning));
        } catch (Exception exception) {
            return error(exception);
        }
    }

    @GetMapping("/test-consumers/{sessionId}/events")
    ResponseEntity<?> testConsumerEvents(@PathVariable String sessionId) {
        return execute(() -> testConsumers.events(sessionId));
    }

    @DeleteMapping("/test-consumers/{sessionId}")
    ResponseEntity<?> stopTestConsumer(@PathVariable String sessionId) {
        return ResponseEntity.ok(testConsumers.stop(sessionId));
    }

    @GetMapping("/consumer-groups")
    ResponseEntity<?> consumerGroups() {
        return execute(service::consumerGroups);
    }

    @GetMapping("/consumer-groups/{groupId}/lag")
    ResponseEntity<?> groupLag(@PathVariable String groupId) {
        return execute(() -> service.groupLag(groupId));
    }

    @PostMapping("/topics")
    ResponseEntity<?> createTopic(@RequestBody CreateTopicRequest request) {
        try {
            service.createTopic(request.name(), request.partitions(), request.replicationFactor(), request.configs());
            return ResponseEntity.status(HttpStatus.CREATED).body(Map.of("status", "CREATED", "name", request.name()));
        } catch (IllegalArgumentException exception) {
            return ResponseEntity.badRequest().body(Map.of("status", "INVALID", "message", KafkaMonitoringService.message(exception)));
        } catch (Exception exception) {
            return error(exception);
        }
    }

    @DeleteMapping("/topics/{name}")
    ResponseEntity<?> deleteTopic(@PathVariable String name) {
        try {
            service.deleteTopic(name);
            return ResponseEntity.ok(Map.of("status", "DELETED", "name", name));
        } catch (Exception exception) {
            return error(exception);
        }
    }

    private static ResponseEntity<?> execute(KafkaCall call) {
        try {
            return ResponseEntity.ok(call.run());
        } catch (Exception exception) {
            return error(exception);
        }
    }

    private static ResponseEntity<Map<String, String>> error(Exception exception) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(Map.of("status", "DOWN", "message", KafkaMonitoringService.message(exception)));
    }

    @FunctionalInterface
    private interface KafkaCall { Object run() throws Exception; }

    public record CreateTopicRequest(String name, int partitions, short replicationFactor, Map<String, String> configs) {}
}
