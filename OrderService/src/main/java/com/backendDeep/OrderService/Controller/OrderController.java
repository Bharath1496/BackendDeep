package com.backendDeep.OrderService.Controller;

import com.backendDeep.OrderService.Producer.OrderProducer;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final OrderProducer orderProducer;

    public OrderController(OrderProducer orderProducer) {
        this.orderProducer = orderProducer;
    }

    @PostMapping("/{orderId}")
    public String createOrder(@PathVariable String orderId) {

        orderProducer.sendOrderEvent(orderId);

        return "Order event submitted to Kafka: " + orderId;
    }

    @PostMapping("/partitioned/{orderId}")
    public String createPartitionedOrder(@PathVariable String orderId) {

        orderProducer.sendPartitionedOrderEvent(orderId);

        return "Partitioned order event submitted: " + orderId;
    }

    @PostMapping("/{orderId}/event/{event}")
    public String publishOrderEvent(@PathVariable String orderId,@PathVariable String event) {

        orderProducer.sendOrderLifecycleEvents(orderId, event);

        return "Event submitted: " + event;
    }

}
