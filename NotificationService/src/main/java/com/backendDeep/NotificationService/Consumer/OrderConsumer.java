package com.backendDeep.NotificationService.Consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class OrderConsumer {

    @KafkaListener(topics = "orders",groupId = "notification-group")
//    @KafkaListener(topics = "orders-partitioned", groupId = "notification-group")
    public void consume(String message) {

//        System.out.println("Message received: " + message);

        System.out.println(
                "Consumer Instance: " +
                        System.getProperty("consumer.instance", "default") +
                        " | Message received: " + message
        );

    }
}
