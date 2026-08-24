package com.orderflow.order.infrastructure.web;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;

import com.orderflow.order.application.CreateOrderCommand;

/** Cuerpo del POST /api/v1/orders. El total no se acepta del cliente: lo calcula el dominio. */
public record CreateOrderRequest(
        @NotNull UUID customerId,

        @NotNull @Pattern(regexp = "^[A-Z]{3}$", message = "currency debe ser ISO-4217 en mayúsculas")
        String currency,

        @NotEmpty @Valid List<LineRequest> lines) {

    public record LineRequest(
            @NotBlank String sku,
            @Positive int qty,

            @NotNull @DecimalMin("0.00") @Digits(integer = 10, fraction = 2)
            BigDecimal unitPrice) {}

    public CreateOrderCommand toCommand() {
        return new CreateOrderCommand(
                customerId,
                currency,
                lines.stream()
                        .map(l -> new CreateOrderCommand.LineCommand(l.sku(), l.qty(), l.unitPrice()))
                        .toList());
    }
}
