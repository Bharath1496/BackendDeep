package com.backendDeep.notification_service.consumer;

import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Service;

@Service
public class OrderConsumer {

    @RabbitListener(queues = "order.queue")
    public void receiveOrderMessage(String message) {

        System.out.println("Message received: " + message);

        System.out.println("Sending notification for: " + message);
    }
}
