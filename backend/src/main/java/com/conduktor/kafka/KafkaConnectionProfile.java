package com.conduktor.kafka;

public record KafkaConnectionProfile(
    String name,
    String bootstrapServers,
    String securityProtocol,
    String saslMechanism,
    String username,
    String password,
    String truststorePath,
    String truststorePassword,
    String keystorePath,
    String keystorePassword
) {
    public String displayName() {
        return name == null || name.isBlank() ? bootstrapServers : name;
    }
}
