package com.backendDeep.NotificationService.Consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class OrderConsumer {

    @KafkaListener(topics = "orders",groupId = "notification-group")
    public void consume(String message) {

        System.out.println("Message received: " + message);

    }
}
