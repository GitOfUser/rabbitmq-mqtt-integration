package com.example.rabbitmqmqtt.producer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.integration.mqtt.outbound.MqttPahoMessageHandler;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

/**
 * MQTT Message Producer
 * Responsible for publishing messages to MQTT topics
 */
@Component
public class MqttProducer {

    @Autowired
    private MqttPahoMessageHandler mqttMessageHandler;

    @Value("${mqtt.topic.publish}")
    private String defaultPublishTopic;

    @Value("${mqtt.topic.qos}")
    private int defaultQos;

    /**
     * Publishes message to the default MQTT topic
     *
     * @param payload Message content to publish
     */
    public void publish(String payload) {
        publish(defaultPublishTopic, payload, defaultQos);
    }

    /**
     * Publishes message to a specified MQTT topic with given QoS
     *
     * @param topic   MQTT topic to publish to
     * @param payload Message content to publish
     * @param qos     Quality of Service level (0, 1, or 2)
     */
    public void publish(String topic, String payload, int qos) {
        // Create message headers with topic and QoS
        Map<String, Object> headers = new HashMap<>();
        headers.put("mqtt_topic", topic);
        headers.put("mqtt_qos", qos);

        // Build message
        Message<String> message = MessageBuilder
                .withPayload(payload)
                .copyHeaders(headers)
                .build();

        // Send message
        mqttMessageHandler.handleMessage(message);
    }
}
