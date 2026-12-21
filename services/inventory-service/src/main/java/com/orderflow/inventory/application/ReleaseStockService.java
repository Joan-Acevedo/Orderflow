package com.orderflow.inventory.application;

import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.orderflow.events.EventEnvelope;
import com.orderflow.events.InventoryReleasedV1;
import com.orderflow.events.PaymentFailedV1;
import com.orderflow.inventory.domain.ReservationLine;
import com.orderflow.inventory.domain.StockMismatchException;
import com.orderflow.inventory.domain.StockReservation;
import com.orderflow.inventory.domain.Warehouse;
import com.orderflow.messaging.listener.PermanentProcessingException;
import com.orderflow.messaging.outbox.OutboxAppender;

/**
 * Compensación de la saga (RF-09, docs/PLAN.md §2.4): el cobro falló, así que se devuelve el stock
 * que la orden tenía apartado y se avisa con {@code inventory.released.v1}. Con ese evento,
 * {@code order-service} pasa la orden de {@code COMPENSATING} a {@code CANCELLED}.
 *
 * <p>Lo llama el listener a través del {@code IdempotentHandler}: la marca de
 * {@code processed_message}, el stock, la reserva y el evento comitean juntos o no comitea ninguno
 * (invariantes 1 y 2).
 *
 * <p><b>Idempotente en dos capas</b> (ADR-015). La marca deduplica por mensaje. El estado de la
 * reserva deduplica por orden, sea cual sea el mensaje que pida liberarla: si ya está
 * {@code RELEASED}, se hace ack sin efecto y <b>sin reemitir</b> el evento, porque el primero ya
 * salió por el outbox con la liberación. La reserva se lee con {@code FOR UPDATE} para que dos
 * liberaciones simultáneas no la vean las dos activa.
 *
 * <p>Los cerrojos se toman en el mismo orden que al reservar, por SKU. Primero se bloquea la fila
 * de la reserva, que ninguna reserva de otra orden toca. Así una liberación y una reserva que
 * compartan SKU esperan la una a la otra en vez de interbloquearse.
 */
@Service
public class ReleaseStockService {

    private static final Logger log = LoggerFactory.getLogger(ReleaseStockService.class);

    private final StockItemRepository stockItems;
    private final StockReservationRepository reservations;
    private final OutboxAppender outbox;

    public ReleaseStockService(
            StockItemRepository stockItems, StockReservationRepository reservations, OutboxAppender outbox) {
        this.stockItems = stockItems;
        this.reservations = reservations;
        this.outbox = outbox;
    }

    @Transactional
    public void release(EventEnvelope<PaymentFailedV1> incoming) {
        UUID orderId = incoming.data().orderId();
        StockReservation reserva =
                reservations.lockByOrderId(orderId).orElseThrow(() -> new ReservationNotFoundException(orderId));

        if (reserva.isReleased()) {
            log.info("La reserva {} de la orden {} ya estaba liberada; no se libera dos veces", reserva.id(), orderId);
            return;
        }

        Warehouse almacen = new Warehouse(stockItems.lockBySkus(
                reserva.lines().stream().map(ReservationLine::sku).distinct().toList()));
        StockReservation liberada;
        try {
            liberada = almacen.release(reserva);
        } catch (StockMismatchException descuadre) {
            // Las filas ya están bloqueadas: lo que se ha leído es lo que hay, y esperar no lo
            // arregla. Como transitoria recorrería los cuatro escalones (más de 12 min) para acabar
            // en la DLQ como retries-exhausted, que despista al diagnosticar (ADR-015)
            throw new PermanentProcessingException(
                    "El almacén no cuadra con la reserva de la orden " + orderId, descuadre);
        }
        stockItems.saveAll(almacen.items());
        reservations.updateStatus(liberada);
        // El motivo es el del cobro fallido, no uno genérico: order-service lo copia a
        // order.cancelled.v1, y "cancelada por PAYMENT_FAILED" no dice si fue la tarjeta o los fondos
        append(
                incoming,
                orderId,
                new InventoryReleasedV1(
                        orderId, liberada.id(), incoming.data().reason().name()));
        log.info(
                "Reserva {} de la orden {} liberada por {}",
                liberada.id(),
                orderId,
                incoming.data().reason());
    }

    /**
     * Encadena el evento de salida con el de entrada: la correlación es la de la saga y la
     * causación, el id del {@code payment.failed.v1} que provocó la liberación.
     */
    private void append(EventEnvelope<PaymentFailedV1> incoming, UUID orderId, InventoryReleasedV1 data) {
        EventEnvelope<InventoryReleasedV1> envelope = EventEnvelope.of(
                ReserveStockService.SOURCE,
                "order/" + orderId,
                data,
                incoming.correlationId(),
                incoming.id(),
                incoming.traceparent());
        outbox.append(envelope, ReserveStockService.AGGREGATE_TYPE, orderId.toString());
    }
}
