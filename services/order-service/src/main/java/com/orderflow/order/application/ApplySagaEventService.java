package com.orderflow.order.application;

import java.time.Instant;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.orderflow.events.EventData;
import com.orderflow.events.EventEnvelope;
import com.orderflow.events.OrderCancelledV1;
import com.orderflow.events.OrderConfirmedV1;
import com.orderflow.messaging.outbox.OutboxAppender;
import com.orderflow.order.domain.Order;
import com.orderflow.order.domain.OrderStatus;
import com.orderflow.order.domain.SagaTransition;

/**
 * Agrega el estado de la saga (RF-12). {@code order-service} consume de vuelta todos los
 * eventos de inventario y de pago, y es el único que sabe en qué punto está la orden.
 *
 * <p>Si un evento llega a tiempo lo decide <b>el dominio</b> ({@link SagaTransition#arrivalAt}),
 * no este servicio ni el listener. Aquí solo se traduce el veredicto a tres caminos (ADR-011):
 *
 * <ul>
 *   <li>a tiempo → se mueve la orden, se registra {@code APPLIED} y, si el estado es terminal,
 *       sale su evento por el outbox;
 *   <li>tardío → se registra {@code IGNORED_OUT_OF_ORDER} y se hace ack. La orden ya no puede
 *       volver al estado que lo admitía: reintentarlo daría el mismo resultado para siempre y
 *       mandarlo a la DLQ convertiría en incidente lo que el diseño ya contempla;
 *   <li>adelantado → se lanza {@link EarlySagaEventException} y el mensaje se reintenta. Falta un
 *       evento anterior que puede estar esperando en un escalón de retry o en otro consumidor.
 *       Ignorarlo dejaría, por ejemplo, una orden cobrada sin confirmar. Si el anterior no llega,
 *       los reintentos se agotan y el mensaje acaba en la DLQ, donde alguien lo ve.
 * </ul>
 *
 * <p>La orden se carga con bloqueo pesimista: dos eventos de la misma saga pueden llegar a la
 * vez a consumidores distintos, y sin el cerrojo los dos leerían el mismo estado de partida y
 * uno de los dos se perdería.
 */
@Service
public class ApplySagaEventService {

    private static final Logger log = LoggerFactory.getLogger(ApplySagaEventService.class);

    static final String SOURCE = "/orderflow/order-service";
    static final String AGGREGATE_TYPE = "order";

    private final OrderRepository orders;
    private final OrderEventLogRepository eventLog;
    private final OutboxAppender outbox;
    private final SagaMetrics metrics;

    public ApplySagaEventService(
            OrderRepository orders, OrderEventLogRepository eventLog, OutboxAppender outbox, SagaMetrics metrics) {
        this.orders = orders;
        this.eventLog = eventLog;
        this.outbox = outbox;
        this.metrics = metrics;
    }

    @Transactional
    public void apply(SagaEventCommand command) {
        UUID orderId = command.orderId();
        Order order = orders.lockById(orderId).orElseThrow(() -> new OrderNotFoundException(orderId));
        OrderStatus origen = order.status();
        SagaTransition transicion = command.transition();
        SagaTransition.Arrival llegada = transicion.arrivalAt(origen);

        switch (llegada) {
            case ON_TIME -> aplicar(command, order, origen);
            case LATE -> {
                eventLog.append(entrada(command, origen, null, SagaEventOutcome.IGNORED_OUT_OF_ORDER), orderId);
                log.info(
                        "Evento {} tardío para la orden {}: está en {} y ya no puede llegar a {}; registrado e ignorado",
                        command.eventType(),
                        orderId,
                        origen,
                        transicion.from());
            }
            // Lanzar revierte también la marca de processed_message: el reintento vuelve a procesarlo
            case EARLY -> throw new EarlySagaEventException(command.eventType(), orderId, origen, transicion.from());
            // Un switch de sentencias sobre un enum no obliga a cubrir todos los casos. Sin esto,
            // un valor nuevo de Arrival comitearía la marca sin efecto: el evento se perdería
            default -> throw new IllegalStateException("Llegada sin tratar: " + llegada);
        }
    }

    private void aplicar(SagaEventCommand command, Order order, OrderStatus origen) {
        UUID orderId = order.id();
        order.transitionTo(command.transition().to());
        orders.updateStatus(order);
        eventLog.append(entrada(command, origen, order.status(), SagaEventOutcome.APPLIED), orderId);

        if (order.status().isTerminal()) {
            String motivo = motivoDeCancelacion(order, command);
            // El evento terminal se escribe en el outbox DENTRO de esta transacción
            // (invariante 1): o la orden queda cerrada y el evento sale, o ninguna de las dos.
            append(command, terminalEvent(order, motivo));
            metrics.orderClosed(order, motivo);
        }
        log.info("Orden {}: {} → {} por {}", orderId, origen, order.status(), command.eventType());
    }

    /**
     * El motivo viene del evento que provocó el cierre; sin él, el timeline diría "cancelada" sin
     * decir por qué. Una orden confirmada no tiene motivo.
     */
    private static String motivoDeCancelacion(Order order, SagaEventCommand command) {
        if (order.status() != OrderStatus.CANCELLED) {
            return null;
        }
        return command.reason() != null ? command.reason() : command.eventType();
    }

    private static OrderTimelineEntry entrada(
            SagaEventCommand command, OrderStatus origen, OrderStatus destino, SagaEventOutcome outcome) {
        return new OrderTimelineEntry(
                command.eventType(), origen, destino, outcome, Instant.now(), command.payloadJson());
    }

    private static EventData terminalEvent(Order order, String motivo) {
        return switch (order.status()) {
            case CONFIRMED -> new OrderConfirmedV1(order.id(), order.statusChangedAt());
            case CANCELLED -> new OrderCancelledV1(order.id(), motivo, order.statusChangedAt());
            default -> throw new IllegalStateException("Estado terminal sin evento definido: " + order.status());
        };
    }

    /**
     * Encadena el evento terminal con el que lo provocó: la correlación es la de la saga y la
     * causación, el id del mensaje que se está procesando.
     */
    private <T extends EventData> void append(SagaEventCommand command, T data) {
        EventEnvelope<T> envelope = EventEnvelope.of(
                SOURCE,
                "order/" + command.orderId(),
                data,
                command.correlationId(),
                command.eventId(),
                command.traceparent());
        outbox.append(envelope, AGGREGATE_TYPE, command.orderId().toString());
    }
}
