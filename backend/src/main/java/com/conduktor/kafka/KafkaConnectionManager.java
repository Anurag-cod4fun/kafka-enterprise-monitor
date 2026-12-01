package com.conduktor.kafka;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.stereotype.Service;

@Service
public class KafkaConnectionManager {
    private static final long TIMEOUT_SECONDS = 8;
    private AdminClient activeClient;
    private KafkaConnectionProfile activeProfile;

    public synchronized Map<String, Object> connect(KafkaConnectionProfile profile) throws Exception {
        validate(profile);
        AdminClient candidate = AdminClient.create(propertiesFor(profile));
        try {
            String clusterId = candidate.describeCluster().clusterId().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            int brokerCount = candidate.describeCluster().nodes().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).size();
            closeActive();
            activeClient = candidate;
            activeProfile = profile;
            return response(profile, clusterId, brokerCount);
        } catch (Exception exception) {
            candidate.close();
            throw exception;
        }
    }

    public synchronized void disconnect() {
        closeActive();
        activeProfile = null;
    }

    public synchronized AdminClient requireClient() {
        if (activeClient == null || activeProfile == null) {
            throw new IllegalStateException("No Kafka connection is active");
        }
        return activeClient;
    }

    public synchronized KafkaConnectionProfile requireProfile() {
        if (activeProfile == null) throw new IllegalStateException("No Kafka connection is active");
        return activeProfile;
    }

    public synchronized Properties consumerProperties() {
        Properties properties = propertiesFor(requireProfile());
        properties.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        properties.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        properties.put("enable.auto.commit", "false");
        properties.put("auto.offset.reset", "earliest");
        properties.put(AdminClientConfig.CLIENT_ID_CONFIG, "conduktor-event-browser");
        return properties;
    }

    public synchronized Properties producerProperties() {
        Properties properties = propertiesFor(requireProfile());
        properties.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        properties.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        properties.put("acks", "all");
        properties.put("enable.idempotence", "true");
        properties.put(AdminClientConfig.CLIENT_ID_CONFIG, "conduktor-event-producer");
        return properties;
    }

    public synchronized Map<String, Object> status() {
        if (activeProfile == null) return Map.of("connected", false);
        return Map.of("connected", true, "name", activeProfile.displayName(), "bootstrapServers", activeProfile.bootstrapServers());
    }

    public synchronized Map<String, Object> settings() {
        KafkaConnectionProfile profile = requireProfile();
        return Map.of("name", profile.displayName(), "bootstrapServers", profile.bootstrapServers(),
            "securityProtocol", valueOr(profile.securityProtocol(), "PLAINTEXT"),
            "saslMechanism", valueOr(profile.saslMechanism(), "N/A"),
            "truststoreConfigured", !isBlank(profile.truststorePath()),
            "keystoreConfigured", !isBlank(profile.keystorePath()));
    }

    private static Properties propertiesFor(KafkaConnectionProfile profile) {
        Properties properties = new Properties();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, profile.bootstrapServers().trim());
        properties.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000);
        properties.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 8000);
        properties.put(AdminClientConfig.CLIENT_ID_CONFIG, "conduktor-operations");
        String protocol = valueOr(profile.securityProtocol(), "PLAINTEXT").toUpperCase();
        properties.put("security.protocol", protocol);
        if (protocol.startsWith("SASL")) {
            String mechanism = valueOr(profile.saslMechanism(), "PLAIN").toUpperCase();
            properties.put("sasl.mechanism", mechanism);
            properties.put("sasl.jaas.config", jaasConfig(mechanism, profile.username(), profile.password()));
        }
        if (protocol.contains("SSL")) {
            putIfPresent(properties, "ssl.truststore.location", profile.truststorePath());
            putIfPresent(properties, "ssl.truststore.password", profile.truststorePassword());
            putIfPresent(properties, "ssl.keystore.location", profile.keystorePath());
            putIfPresent(properties, "ssl.keystore.password", profile.keystorePassword());
        }
        return properties;
    }

    private static String jaasConfig(String mechanism, String username, String password) {
        String loginModule = mechanism.startsWith("SCRAM") ? "org.apache.kafka.common.security.scram.ScramLoginModule" : "org.apache.kafka.common.security.plain.PlainLoginModule";
        return loginModule + " required username=\"" + escape(username) + "\" password=\"" + escape(password) + "\";";
    }

    private static String escape(String value) {
        return valueOr(value, "").replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static void validate(KafkaConnectionProfile profile) {
        if (profile == null || profile.bootstrapServers() == null || profile.bootstrapServers().isBlank()) throw new IllegalArgumentException("A Kafka host and port are required");
        String protocol = valueOr(profile.securityProtocol(), "PLAINTEXT").toUpperCase();
        if (protocol.startsWith("SASL") && (isBlank(profile.username()) || isBlank(profile.password()))) throw new IllegalArgumentException("Username and password are required for SASL connections");
        if (protocol.contains("SSL") && isBlank(profile.truststorePath())) throw new IllegalArgumentException("A truststore path is required for SSL connections");
    }

    private static boolean isBlank(String value) { return value == null || value.isBlank(); }
    private static String valueOr(String value, String fallback) { return isBlank(value) ? fallback : value; }
    private static void putIfPresent(Properties properties, String key, String value) { if (!isBlank(value)) properties.put(key, value); }

    private static Map<String, Object> response(KafkaConnectionProfile profile, String clusterId, int brokers) {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("connected", true);
        response.put("name", profile.displayName());
        response.put("bootstrapServers", profile.bootstrapServers());
        response.put("clusterId", clusterId);
        response.put("brokers", brokers);
        return response;
    }

    private void closeActive() {
        if (activeClient != null) activeClient.close();
        activeClient = null;
    }
}
