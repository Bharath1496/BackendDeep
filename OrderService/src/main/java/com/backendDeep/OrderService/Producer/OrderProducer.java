package com.backendDeep.OrderService.Producer;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class OrderProducer {

    private static final String TOPIC = "orders";

    private final KafkaTemplate<String, String> kafkaTemplate;

    public OrderProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendOrderEvent(String orderId) {

        String message = "Order Created: " + orderId;

        kafkaTemplate.send(TOPIC, orderId, message)
                .whenComplete((result, exception) -> {

                    if (exception == null) {
                        System.out.println("Message sent successfully: " + message);

                        System.out.println("Partition: " +result.getRecordMetadata().partition());

                        System.out.println("Offset: " +result.getRecordMetadata().offset());

                    } else {
                        System.err.println("Failed to send message: " +exception.getMessage());
                    }
                });
    }

    private static final String PARTITIONED_TOPIC = "orders-partitioned";

    public void sendPartitionedOrderEvent(String orderId) {

        String message = "Order Created: " + orderId;

        kafkaTemplate.send(PARTITIONED_TOPIC, orderId, message)
                .whenComplete((result, exception) -> {

                    if (exception == null) {
                        System.out.println("Message: " + message);
                        System.out.println("Key: " + orderId);
                        System.out.println("Partition: " + result.getRecordMetadata().partition());
                        System.out.println("Offset: " + result.getRecordMetadata().offset());
                    } else {
                        System.err.println("Failed: " + exception.getMessage());
                    }
                });
    }


    public void sendOrderLifecycleEvents(String orderId, String event) {

        kafkaTemplate.send(PARTITIONED_TOPIC,orderId,event
        ).whenComplete((result, exception) -> {

            if (exception == null) {
                System.out.println("Event: " + event);
                System.out.println("Key: " + orderId);
                System.out.println("Partition: " +
                        result.getRecordMetadata().partition());
                System.out.println("Offset: " +
                        result.getRecordMetadata().offset());
            } else {
                System.err.println("Failed: " + exception.getMessage());
            }
        });
    }

}
