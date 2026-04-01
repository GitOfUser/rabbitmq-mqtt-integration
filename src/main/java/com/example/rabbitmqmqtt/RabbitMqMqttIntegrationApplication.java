package com.example.rabbitmqmqtt;

import com.example.rabbitmqmqtt.producer.MqttProducer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Spring Boot Application Main Class
 * Entry point for the RabbitMQ MQTT Integration Demo
 */
@SpringBootApplication
public class RabbitMqMqttIntegrationApplication implements CommandLineRunner {

    private static final DateTimeFormatter FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    @Autowired
    private MqttProducer mqttProducer;

    public static void main(String[] args) {
        SpringApplication.run(RabbitMqMqttIntegrationApplication.class, args);
    }

    /**
     * Runs after the application starts
     * Demonstrates MQTT message publishing
     */
    @Override
    public void run(String... args) throws Exception {
        System.out.println("RabbitMQ MQTT Integration Demo started");
        System.out.println("===================================");
        System.out.println("1. Make sure RabbitMQ is running and rabbitmq_mqtt plugin is enabled");
        System.out.println("2. MQTT client is connecting to: tcp://localhost:1883");
        System.out.println("3. Subscribed to topic: demo/subscribe");
        System.out.println("4. Publishing messages to topic: demo/publish");
        System.out.println("===================================");

        // Publish a welcome message
        String welcomeMessage = String.format("{\"message\": \"Welcome to RabbitMQ MQTT Integration\", \"timestamp\": \"%s\"}", LocalDateTime.now().format(FORMATTER));
        mqttProducer.publish(welcomeMessage);
        System.out.printf("[%s] Published welcome message: %s%n", LocalDateTime.now().format(FORMATTER), welcomeMessage);

        // Schedule periodic message publishing every 5 seconds
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        executor.scheduleAtFixedRate(() -> {
            String periodicMessage = String.format("{\"message\": \"Periodic update\", \"counter\": %d, \"timestamp\": \"%s\"}", 
                    System.currentTimeMillis() / 1000 % 1000, LocalDateTime.now().format(FORMATTER));
            mqttProducer.publish(periodicMessage);
            System.out.printf("[%s] Published periodic message: %s%n", LocalDateTime.now().format(FORMATTER), periodicMessage);
        }, 5, 5, TimeUnit.SECONDS);

        // Keep the application running
        Runtime.getRuntime().addShutdownHook(new Thread(executor::shutdown));
    }
}
