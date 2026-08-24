package com.orderflow.order.application;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

/** Entrada del caso de uso de creación. El total NO viene del cliente: lo calcula el dominio. */
public record CreateOrderCommand(UUID customerId, String currency, List<LineCommand> lines) {

    public record LineCommand(String sku, int qty, BigDecimal unitPrice) {}
}
