package com.orderflow.inventory.application;

import java.util.List;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.orderflow.events.EventData;
import com.orderflow.events.EventEnvelope;
import com.orderflow.events.InventoryReservationFailedV1;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.inventory.domain.MissingStock;
import com.orderflow.inventory.domain.RejectionReason;
import com.orderflow.inventory.domain.ReservationLine;
import com.orderflow.inventory.domain.ReservationOutcome;
import com.orderflow.inventory.domain.StockReservation;
import com.orderflow.inventory.domain.Warehouse;
import com.orderflow.messaging.outbox.OutboxAppender;

/**
 * Reserva el stock de una orden y escribe su evento de salida en el outbox, todo en la MISMA
 * transacción (invariante 1). Publicar al broker es trabajo del OutboxPublisher.
 *
 * <p>Lo llama el listener a través del {@code IdempotentHandler}, que abre la transacción y
 * mete en ella la marca de {@code processed_message}: la marca, el stock, la reserva y el
 * evento comitean juntos o no comitea ninguno.
 *
 * <p>La reserva siempre produce un evento, tanto si sale bien como si no. Un rechazo silencioso
 * dejaría la orden esperando en PENDING hasta el timeout de saga.
 */
@Service
public class ReserveStockService {

    private static final Logger log = LoggerFactory.getLogger(ReserveStockService.class);

    static final String SOURCE = "/orderflow/inventory-service";
    static final String AGGREGATE_TYPE = "stock_reservation";

    private final StockItemRepository stockItems;
    private final StockReservationRepository reservations;
    private final OutboxAppender outbox;

    public ReserveStockService(
            StockItemRepository stockItems, StockReservationRepository reservations, OutboxAppender outbox) {
        this.stockItems = stockItems;
        this.reservations = reservations;
        this.outbox = outbox;
    }

    @Transactional
    public void reserve(EventEnvelope<OrderCreatedV1> incoming) {
        UUID orderId = incoming.data().orderId();

        // Segunda línea de defensa (docs/PLAN.md §4.5): si processed_message no atrapó el
        // duplicado —purgado por retención, o el mismo pedido llegado con otro id de evento—,
        // el UNIQUE (order_id) lo haría fallar. Comprobarlo aquí lo convierte en un no-op
        // silencioso en vez de en una violación de constraint que acabaría en la DLQ.
        // También frena la reserva de una orden que venció antes de llegar aquí: el timeout dejó
        // una lápida, una reserva liberada sin líneas (ADR-016).
        if (reservations.existsForOrder(orderId)) {
            log.info("La orden {} ya tenía reserva, activa, liberada o cerrada por timeout; no se reserva", orderId);
            return;
        }

        List<ReservationLine> pedido = incoming.data().lines().stream()
                .map(linea -> new ReservationLine(linea.sku(), linea.qty()))
                .toList();
        Warehouse almacen = new Warehouse(stockItems.lockBySkus(
                pedido.stream().map(ReservationLine::sku).distinct().toList()));

        switch (almacen.reserve(orderId, pedido)) {
            case ReservationOutcome.Reserved reservado -> {
                stockItems.saveAll(almacen.items());
                reservations.save(reservado.reservation());
                append(incoming, orderId, reservedEvent(reservado.reservation(), incoming.data()));
                log.info(
                        "Reserva {} creada para la orden {}",
                        reservado.reservation().id(),
                        orderId);
            }
            case ReservationOutcome.Rejected rechazado -> {
                append(incoming, orderId, failedEvent(orderId, rechazado));
                log.info("Reserva rechazada para la orden {}: {}", orderId, rechazado.reason());
            }
        }
    }

    /**
     * El importe y la divisa se copian del evento de entrada: son contexto de saga para que el
     * cobro sea autónomo, no datos de inventario. Lo que cuesta esta copia, en ADR-009.
     */
    private static InventoryReservedV1 reservedEvent(StockReservation reservation, OrderCreatedV1 orden) {
        return new InventoryReservedV1(
                reservation.orderId(),
                reservation.id(),
                reservation.lines().stream()
                        .map(linea -> new InventoryReservedV1.Line(linea.sku(), linea.qty()))
                        .toList(),
                orden.totalAmount(),
                orden.currency());
    }

    private static InventoryReservationFailedV1 failedEvent(UUID orderId, ReservationOutcome.Rejected rechazado) {
        return new InventoryReservationFailedV1(
                orderId,
                toContract(rechazado.reason()),
                rechazado.missing().stream()
                        .map(ReserveStockService::toContract)
                        .toList());
    }

    /** El dominio no importa el contrato de eventos (invariante 4): la traducción vive aquí. */
    private static InventoryReservationFailedV1.Reason toContract(RejectionReason reason) {
        return switch (reason) {
            case OUT_OF_STOCK -> InventoryReservationFailedV1.Reason.OUT_OF_STOCK;
            case UNKNOWN_SKU -> InventoryReservationFailedV1.Reason.UNKNOWN_SKU;
        };
    }

    private static InventoryReservationFailedV1.MissingLine toContract(MissingStock missing) {
        return new InventoryReservationFailedV1.MissingLine(missing.sku(), missing.requested(), missing.available());
    }

    /**
     * Encadena el evento de salida con el de entrada: la correlación es la de la saga y la
     * causación, el id del mensaje que se está procesando. La correlación filtra la saga en Jaeger
     * ({@code orderflow.correlation_id}) y la causación dice qué evento provocó cuál.
     */
    private <T extends EventData> void append(EventEnvelope<OrderCreatedV1> incoming, UUID orderId, T data) {
        EventEnvelope<T> envelope =
                EventEnvelope.of(SOURCE, "order/" + orderId, data, incoming.correlationId(), incoming.id());
        outbox.append(envelope, AGGREGATE_TYPE, orderId.toString());
    }
}
