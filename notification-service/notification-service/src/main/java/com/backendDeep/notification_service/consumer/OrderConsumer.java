package com.backendDeep.notification_service.consumer;

import com.rabbitmq.client.Channel;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

import java.io.IOException;

@Service
public class OrderConsumer {

//    @RabbitListener(queues = "order.queue")
//    public void receiveOrderMessage(String message) {
//
////        System.out.println("Message received: " + message);
//
////      System.out.println("Sending notification for: " + message);
//
//        System.out.println("Processing message: " + message);
//        throw new RuntimeException("Simulating notification failure");
//    }

    @RabbitListener(queues = "order.queue")
    public void receiveOrderMessage(
            String message,
            Channel channel,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag
    ) throws IOException {

//        System.out.println("Received: " + message);
//
//        // Simulate successful business processing
//        System.out.println("Processing order notification...");
//
//        // Acknowledge only after successful processing
//        channel.basicAck(deliveryTag, false);
//
//        System.out.println("Message acknowledged!");

        System.out.println("Received: " + message);

        System.out.println("Processing started...");

        try {
            Thread.sleep(60000); // Keep processing for 60 seconds
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }

        channel.basicAck(deliveryTag, false);

        System.out.println("Message acknowledged!");
    }
}
