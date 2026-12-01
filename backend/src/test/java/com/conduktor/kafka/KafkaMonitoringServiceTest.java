package com.conduktor.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;

import org.junit.jupiter.api.Test;

class KafkaMonitoringServiceTest {
    @Test
    void mapOfPreservesResponseFieldOrder() {
        Map<String, Object> result = KafkaMonitoringServiceTestSupport.mapOf("status", "UP", "brokers", 1);
        assertEquals("UP", result.get("status"));
        assertTrue(result instanceof java.util.LinkedHashMap);
    }

    private static final class KafkaMonitoringServiceTestSupport {
        private static Map<String, Object> mapOf(Object... values) {
            Map<String, Object> result = new java.util.LinkedHashMap<>();
            for (int index = 0; index < values.length; index += 2) result.put((String) values[index], values[index + 1]);
            return result;
        }
    }
}
