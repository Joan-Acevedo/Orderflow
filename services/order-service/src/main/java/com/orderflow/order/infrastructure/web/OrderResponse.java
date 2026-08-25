package com.orderflow.order.infrastructure.web;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import com.orderflow.order.domain.Order;

public record OrderResponse(
        UUID id,
        UUID customerId,
        String status,
        List<LineResponse> lines,
        BigDecimal totalAmount,
        String currency,
        Instant createdAt) {

    public record LineResponse(String sku, int qty, BigDecimal unitPrice) {}

    public static OrderResponse from(Order order) {
        return new OrderResponse(
                order.id(),
                order.customerId(),
                order.status().name(),
                order.lines().stream()
                        .map(l -> new LineResponse(l.sku(), l.qty(), l.unitPrice()))
                        .toList(),
                order.totalAmount(),
                order.currency(),
                order.createdAt());
    }
}
