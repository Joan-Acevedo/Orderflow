package com.orderflow.order.infrastructure.web;

import java.net.URI;
import java.util.UUID;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriComponentsBuilder;

import com.orderflow.order.application.GetOrderService;
import com.orderflow.order.infrastructure.web.IdempotentCreateOrderHandler.Result;

@RestController
@RequestMapping("/api/v1/orders")
public class OrderController {

    private final IdempotentCreateOrderHandler createOrder;
    private final GetOrderService getOrder;

    public OrderController(IdempotentCreateOrderHandler createOrder, GetOrderService getOrder) {
        this.createOrder = createOrder;
        this.getOrder = getOrder;
    }

    @PostMapping
    public ResponseEntity<String> create(
            @RequestHeader("Idempotency-Key") @NotBlank @Size(max = 128) String idempotencyKey,
            @Valid @RequestBody CreateOrderRequest request,
            UriComponentsBuilder uriBuilder) {
        // El cuerpo devuelto es SIEMPRE el grabado bajo la clave: byte a byte la misma
        // respuesta tanto en la primera petición como en los reintentos (RF-06).
        Result result = createOrder.handle(idempotencyKey, request);
        URI location = uriBuilder
                .path("/api/v1/orders/{id}")
                .buildAndExpand(result.orderId())
                .toUri();
        return ResponseEntity.status(result.status())
                .location(location)
                .contentType(MediaType.APPLICATION_JSON)
                .body(result.bodyJson());
    }

    @GetMapping("/{id}")
    public OrderResponse get(@PathVariable UUID id) {
        return OrderResponse.from(getOrder.getById(id));
    }
}
