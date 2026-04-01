package com.example.rabbitmqmqtt.consumer;

import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * MQTT Message Consumer
 * Responsible for handling messages received from MQTT topics
 */
@Component
public class MqttConsumer {

    private static final DateTimeFormatter FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    /**
     * Processes messages received from MQTT topics
     * This method is called by the MQTT inbound adapter when a message is received
     *
     * @param payload Received message content
     */
    public void handleMessage(String payload) {
        String timestamp = LocalDateTime.now().format(FORMATTER);
        System.out.printf("[%s] Received MQTT message: %s%n", timestamp, payload);
        // Additional business logic can be added here
    }
}
