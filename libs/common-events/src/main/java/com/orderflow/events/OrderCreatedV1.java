package com.orderflow.events;

import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Una orden nueva quedó registrada y espera reserva de inventario. */
public record OrderCreatedV1(UUID orderId, UUID customerId, List<Line> lines, BigDecimal totalAmount, String currency)
        implements EventData {

    public static final String TYPE = "order.created.v1";

    public OrderCreatedV1 {
        Objects.requireNonNull(orderId, "orderId");
        Objects.requireNonNull(customerId, "customerId");
        Objects.requireNonNull(totalAmount, "totalAmount");
        Objects.requireNonNull(currency, "currency");
        lines = List.copyOf(lines);
        if (lines.isEmpty()) {
            throw new IllegalArgumentException("Una orden tiene al menos una línea");
        }
    }

    public record Line(String sku, int qty, BigDecimal unitPrice) {
        public Line {
            Objects.requireNonNull(sku, "sku");
            Objects.requireNonNull(unitPrice, "unitPrice");
            if (qty <= 0) {
                throw new IllegalArgumentException("qty debe ser positivo: " + qty);
            }
        }
    }

    @Override
    public String eventType() {
        return TYPE;
    }
}
