package com.orderflow.order.application;

import java.util.List;
import java.util.UUID;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Timeline consultable de la orden (RF-12): qué eventos llegaron, cuáles movieron el estado y
 * cuáles se ignoraron por venir fuera de orden.
 *
 * <p>Es la ventana que hace verificable la saga desde fuera. Sin ella, "la orden se confirmó
 * sola atravesando tres servicios" solo se puede comprobar leyendo logs.
 */
@Service
public class GetOrderTimelineService {

    private final OrderRepository orders;
    private final OrderEventLogRepository eventLog;

    public GetOrderTimelineService(OrderRepository orders, OrderEventLogRepository eventLog) {
        this.orders = orders;
        this.eventLog = eventLog;
    }

    @Transactional(readOnly = true)
    public List<OrderTimelineEntry> timelineOf(UUID orderId) {
        // Se comprueba la orden aparte para distinguir "no existe" (404) de "existe y todavía
        // no le ha pasado nada" (200 con lista vacía). Sin esto, ambas darían lo mismo.
        if (orders.findById(orderId).isEmpty()) {
            throw new OrderNotFoundException(orderId);
        }
        return eventLog.findByOrderId(orderId);
    }
}
