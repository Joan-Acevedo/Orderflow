package com.orderflow.order.application;

import java.util.List;
import java.util.UUID;

/** Puerto del registro de eventos de la orden. Solo se añade y se lee: nada se actualiza. */
public interface OrderEventLogRepository {

    void append(OrderTimelineEntry entry, UUID orderId);

    List<OrderTimelineEntry> findByOrderId(UUID orderId);
}
