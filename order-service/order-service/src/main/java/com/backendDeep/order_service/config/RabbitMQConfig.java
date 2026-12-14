package com.backendDeep.order_service.config;

import org.springframework.amqp.core.*;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitMQConfig {

    public static final String EXCHANGE = "order.exchange";
    public static final String QUEUE = "order.queue";
    public static final String BINDING_KEY = "order.*";

    public static final String DLX = "order.dlx";
    public static final String DLQ = "order.dlq";
    public static final String DLQ_ROUTING_KEY = "order.failed";

    @Bean
    public TopicExchange orderExchange() {
        return new TopicExchange(EXCHANGE);
    }

    @Bean
    public DirectExchange deadLetterExchange() {
        return new DirectExchange(DLX);
    }

    @Bean
    public Queue orderQueue() {
        return QueueBuilder.durable(QUEUE)
                .withArgument("x-dead-letter-exchange", DLX)
                .withArgument("x-dead-letter-routing-key", DLQ_ROUTING_KEY)
                .build();
    }

    @Bean
    public Queue deadLetterQueue() {
        return QueueBuilder.durable(DLQ).build();
    }

    @Bean
    public Binding orderBinding(
            Queue orderQueue,
            TopicExchange orderExchange) {

        return BindingBuilder.bind(orderQueue)
                .to(orderExchange)
                .with(BINDING_KEY);
    }

    @Bean
    public Binding deadLetterBinding(
            Queue deadLetterQueue,
            DirectExchange deadLetterExchange) {

        return BindingBuilder.bind(deadLetterQueue)
                .to(deadLetterExchange)
                .with(DLQ_ROUTING_KEY);
    }

    @Bean
    public ApplicationRunner declareRabbitInfrastructure(
            AmqpAdmin amqpAdmin,
            TopicExchange orderExchange,
            DirectExchange deadLetterExchange,
            Queue orderQueue,
            Queue deadLetterQueue,
            Binding orderBinding,
            Binding deadLetterBinding) {

        return args -> {
            amqpAdmin.declareExchange(orderExchange);
            amqpAdmin.declareExchange(deadLetterExchange);

            amqpAdmin.declareQueue(orderQueue);
            amqpAdmin.declareQueue(deadLetterQueue);

            amqpAdmin.declareBinding(orderBinding);
            amqpAdmin.declareBinding(deadLetterBinding);

            System.out.println("RabbitMQ infrastructure declared!");
        };
    }
}
