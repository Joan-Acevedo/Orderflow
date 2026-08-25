package com.orderflow.order.infrastructure.web;

import java.net.URI;
import java.util.UUID;

import jakarta.validation.Valid;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriComponentsBuilder;

import com.orderflow.order.application.CreateOrderService;
import com.orderflow.order.application.GetOrderService;
import com.orderflow.order.domain.Order;

@RestController
@RequestMapping("/api/v1/orders")
public class OrderController {

    private final CreateOrderService createOrder;
    private final GetOrderService getOrder;

    public OrderController(CreateOrderService createOrder, GetOrderService getOrder) {
        this.createOrder = createOrder;
        this.getOrder = getOrder;
    }

    @PostMapping
    public ResponseEntity<OrderResponse> create(
            @Valid @RequestBody CreateOrderRequest request, UriComponentsBuilder uriBuilder) {
        Order order = createOrder.create(request.toCommand());
        URI location = uriBuilder
                .path("/api/v1/orders/{id}")
                .buildAndExpand(order.id())
                .toUri();
        return ResponseEntity.created(location).body(OrderResponse.from(order));
    }

    @GetMapping("/{id}")
    public OrderResponse get(@PathVariable UUID id) {
        return OrderResponse.from(getOrder.getById(id));
    }
}
