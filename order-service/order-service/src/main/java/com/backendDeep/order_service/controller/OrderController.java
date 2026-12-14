package com.backendDeep.order_service.controller;

import com.backendDeep.order_service.producer.OrderProducer;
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

        String message = "Order payment updated: " + orderId;

        orderProducer.sendOrderMessage(message);

        return "Order event published successfully!";
    }
}
