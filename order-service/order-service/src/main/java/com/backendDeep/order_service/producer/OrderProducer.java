package com.backendDeep.order_service.producer;

import com.backendDeep.order_service.config.RabbitMQConfig;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

@Service
public class OrderProducer {

    private final RabbitTemplate rabbitTemplate;

    public OrderProducer(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    public void sendOrderMessage(String message) {

        rabbitTemplate.convertAndSend(
                RabbitMQConfig.EXCHANGE,
                "order.created",
//                "order.payment.completed",
//                RabbitMQConfig.ROUTING_KEY,
                message
        );

        System.out.println("Message published: " + message);
    }
}