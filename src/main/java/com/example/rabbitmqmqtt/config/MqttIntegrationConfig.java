package com.example.rabbitmqmqtt.config;

import com.example.rabbitmqmqtt.consumer.MqttConsumer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.integration.annotation.IntegrationComponentScan;
import org.springframework.integration.annotation.MessagingGateway;
import org.springframework.integration.annotation.ServiceActivator;
import org.springframework.integration.channel.DirectChannel;
import org.springframework.integration.mqtt.core.MqttPahoClientFactory;
import org.springframework.integration.mqtt.inbound.MqttPahoMessageDrivenChannelAdapter;
import org.springframework.integration.mqtt.outbound.MqttPahoMessageHandler;
import org.springframework.integration.mqtt.support.DefaultPahoMessageConverter;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.MessageHandler;

/**
 * MQTT Integration Configuration
 * Configures MQTT inbound and outbound adapters
 */
@Configuration
@IntegrationComponentScan
public class MqttIntegrationConfig {

    @Value("${mqtt.broker.client-id}")
    private String clientId;

    @Value("${mqtt.topic.subscribe}")
    private String subscribeTopic;

    @Value("${mqtt.topic.qos}")
    private int qos;

    private final MqttConsumer mqttConsumer;

    public MqttIntegrationConfig(MqttConsumer mqttConsumer) {
        this.mqttConsumer = mqttConsumer;
    }

    /**
     * Message channel for MQTT inbound messages
     */
    @Bean
    public MessageChannel mqttInputChannel() {
        return new DirectChannel();
    }

    /**
     * Message channel for MQTT outbound messages
     */
    @Bean
    public MessageChannel mqttOutputChannel() {
        return new DirectChannel();
    }

    /**
     * MQTT Inbound Adapter
     * Subscribes to MQTT topics and forwards messages to the input channel
     */
    @Bean
    public MqttPahoMessageDrivenChannelAdapter mqttInboundAdapter(MqttPahoClientFactory clientFactory) {
        String inboundClientId = clientId + "-inbound";
        MqttPahoMessageDrivenChannelAdapter adapter = new MqttPahoMessageDrivenChannelAdapter(
                inboundClientId, clientFactory, subscribeTopic);
        adapter.setCompletionTimeout(5000);
        adapter.setConverter(new DefaultPahoMessageConverter());
        adapter.setQos(qos);
        adapter.setOutputChannel(mqttInputChannel());
        return adapter;
    }

    /**
     * Service Activator for MQTT inbound messages
     * Routes messages from the input channel to the consumer's handleMessage method
     */
    @Bean
    @ServiceActivator(inputChannel = "mqttInputChannel")
    public MessageHandler mqttInboundHandler() {
        return message -> {
            String payload = (String) message.getPayload();
            mqttConsumer.handleMessage(payload);
        };
    }

    /**
     * MQTT Outbound Adapter
     * Publishes messages from the output channel to MQTT topics
     */
    @Bean
    @ServiceActivator(inputChannel = "mqttOutputChannel")
    public MqttPahoMessageHandler mqttOutboundAdapter(MqttPahoClientFactory clientFactory) {
        String outboundClientId = clientId + "-outbound";
        MqttPahoMessageHandler handler = new MqttPahoMessageHandler(outboundClientId, clientFactory);
        handler.setAsync(true);
        handler.setDefaultTopic("demo/publish");
        handler.setDefaultQos(qos);
        return handler;
    }

    /**
     * MQTT Messaging Gateway
     * Provides a simple interface for sending messages to MQTT topics
     */
    @MessagingGateway(defaultRequestChannel = "mqttOutputChannel")
    public interface MqttGateway {
        /**
         * Sends a message to the default MQTT topic
         *
         * @param payload Message content
         */
        void sendToMqtt(String payload);

        /**
         * Sends a message to a specified MQTT topic
         *
         * @param topic   MQTT topic
         * @param payload Message content
         */
        void sendToMqtt(String topic, String payload);

        /**
         * Sends a message to a specified MQTT topic with a specific QoS
         *
         * @param topic   MQTT topic
         * @param qos     Quality of Service level
         * @param payload Message content
         */
        void sendToMqtt(String topic, int qos, String payload);
    }
}
