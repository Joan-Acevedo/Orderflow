package com.orderflow.order.application;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.orderflow.events.EventData;
import com.orderflow.events.EventEnvelope;
import com.orderflow.events.EventJson;
import com.orderflow.events.OrderCancelledV1;
import com.orderflow.events.OrderTimedOutV1;
import com.orderflow.messaging.outbox.OutboxAppender;
import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.OrderStatus;

/**
 * Vence la saga de UNA orden parada (RF-11, ADR-016). Cada orden va en su propia transacción: el
 * cerrojo dura lo que dura una orden, y una orden que falla no revierte a las demás del barrido.
 *
 * <p>La orden se carga con {@code SELECT … FOR UPDATE} y se vuelve a comprobar que sigue parada.
 * Entre el barrido y el cerrojo un evento de la saga puede haberla movido, y entonces no se toca.
 * Esa comprobación, y no ShedLock, es lo que hace inocuo que dos barridos coincidan: el segundo
 * espera al cerrojo y encuentra la orden ya vencida.
 *
 * <p>Vencerla escribe, en la misma transacción, el nuevo estado, la fila del timeline y
 * {@code order.timed_out.v1} en el outbox (invariante 1). Ese evento es el que hace a inventario
 * devolver el stock. Desde {@code PENDING} la orden se cierra ya y sale también
 * {@code order.cancelled.v1}, porque no hay nada que esperar. Desde {@code INVENTORY_RESERVED} la
 * orden queda en {@code COMPENSATING} y se cancela cuando llegue {@code inventory.released.v1},
 * igual que tras un pago fallido.
 */
@Service
public class SagaTimeoutService {

    private static final Logger log = LoggerFactory.getLogger(SagaTimeoutService.class);

    private final OrderRepository orders;
    private final OrderEventLogRepository eventLog;
    private final OutboxAppender outbox;
    private final SagaMetrics metrics;

    public SagaTimeoutService(
            OrderRepository orders, OrderEventLogRepository eventLog, OutboxAppender outbox, SagaMetrics metrics) {
        this.orders = orders;
        this.eventLog = eventLog;
        this.outbox = outbox;
        this.metrics = metrics;
    }

    /**
     * @return si la orden venció; {@code false} si ya no estaba parada al tomar el cerrojo
     */
    @Transactional
    public boolean expire(UUID orderId, Instant cutoff) {
        Optional<Order> cargada = orders.lockById(orderId);
        if (cargada.isEmpty()) {
            // las órdenes no se borran: si falta, alguien la quitó a mano y no hay nada que vencer
            log.warn("La orden {} salió en el barrido del timeout pero ya no existe", orderId);
            return false;
        }
        Order order = cargada.get();
        if (!order.isStalledSince(cutoff)) {
            log.debug(
                    "La orden {} ya no está parada: está en {} desde {}; un evento de la saga llegó antes que el timeout",
                    orderId,
                    order.status(),
                    order.statusChangedAt());
            return false;
        }

        OrderStatus origen = order.status();
        order.timeOut(cutoff);
        orders.updateStatus(order);

        EventEnvelope<OrderTimedOutV1> vencimiento =
                envolver(order, new OrderTimedOutV1(orderId, order.statusChangedAt()), null);
        outbox.append(vencimiento, ApplySagaEventService.AGGREGATE_TYPE, orderId.toString());
        // El timeline registra el vencimiento con el sobre que sale, igual que un evento recibido:
        // es lo que movió la orden, y GET /orders/{id}/events lo enseña junto a los demás
        eventLog.append(
                new OrderTimelineEntry(
                        OrderTimedOutV1.TYPE,
                        origen,
                        order.status(),
                        SagaEventOutcome.APPLIED,
                        order.statusChangedAt(),
                        EventJson.toJson(vencimiento)),
                orderId);

        if (order.status().isTerminal()) {
            // La causación es el vencimiento: en la traza se ve que lo cancelado es su consecuencia
            outbox.append(
                    envolver(
                            order,
                            new OrderCancelledV1(orderId, OrderTimedOutV1.REASON, order.statusChangedAt()),
                            vencimiento.id()),
                    ApplySagaEventService.AGGREGATE_TYPE,
                    orderId.toString());
            // Desde INVENTORY_RESERVED la orden no se cierra aquí: cuenta cuando vuelva el stock,
            // en ApplySagaEventService, con el SAGA_TIMEOUT que trae inventory.released.v1
            metrics.orderClosed(order, OrderTimedOutV1.REASON);
        }
        log.info(
                "Saga de la orden {} vencida: {} → {} (parada desde antes de {})",
                orderId,
                origen,
                order.status(),
                cutoff);
        return true;
    }

    /**
     * El vencimiento no lo provoca ningún evento: no hay causación ni traza entrante. La correlación
     * es la de la saga, para que el vencimiento aparezca en el timeline y en Jaeger con el resto.
     */
    private static <T extends EventData> EventEnvelope<T> envolver(Order order, T data, String causationId) {
        return EventEnvelope.of(
                ApplySagaEventService.SOURCE, "order/" + order.id(), data, order.correlationId(), causationId, null);
    }
}
