package com.backendDeep.order_service.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.boot.ApplicationRunner;

@Configuration
public class RabbitMQConfig {

    public static final String EXCHANGE = "order.exchange";
    public static final String QUEUE = "order.queue";
//    public static final String ROUTING_KEY = "order.created";
    public static final String BINDING_KEY = "order.*";

    @Bean
    public TopicExchange orderExchange() {
        return new TopicExchange(EXCHANGE);
    }

    @Bean
    public Queue orderQueue() {
        return new Queue(QUEUE, true);
    }

    @Bean
    public Binding orderBinding(Queue orderQueue,TopicExchange orderExchange) {

        return BindingBuilder
                .bind(orderQueue)
                .to(orderExchange)
                .with(BINDING_KEY);
    }

    @Bean
    public ApplicationRunner declareRabbitInfrastructure(
            AmqpAdmin amqpAdmin,
            TopicExchange orderExchange,
            Queue orderQueue,
            Binding orderBinding) {

        return args -> {
            amqpAdmin.declareExchange(orderExchange);
            amqpAdmin.declareQueue(orderQueue);
            amqpAdmin.declareBinding(orderBinding);

            System.out.println("RabbitMQ exchange, queue and binding declared!");
        };
    }
}
