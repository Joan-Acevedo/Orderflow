package com.orderflow.inventory.application;

import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.orderflow.events.EventEnvelope;
import com.orderflow.events.InventoryReleasedV1;
import com.orderflow.events.OrderTimedOutV1;
import com.orderflow.events.PaymentFailedV1;
import com.orderflow.inventory.domain.ReservationLine;
import com.orderflow.inventory.domain.StockMismatchException;
import com.orderflow.inventory.domain.StockReservation;
import com.orderflow.inventory.domain.Warehouse;
import com.orderflow.messaging.listener.PermanentProcessingException;
import com.orderflow.messaging.outbox.OutboxAppender;

/**
 * Compensación de la saga (RF-09, docs/PLAN.md §2.4): se devuelve el stock que la orden tenía
 * apartado y se avisa con {@code inventory.released.v1}. Con ese evento, {@code order-service} pasa
 * la orden de {@code COMPENSATING} a {@code CANCELLED}. La piden dos hechos: que el cobro falló
 * ({@code payment.failed.v1}, tarea 3.6) o que la saga venció ({@code order.timed_out.v1}, tarea
 * 3.7, ADR-016).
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

    /**
     * El cobro falló. Una orden sin reserva aquí es causalmente imposible, porque el pago necesita
     * la reserva, y va a la DLQ al primer intento (ADR-015).
     */
    @Transactional
    public void release(EventEnvelope<PaymentFailedV1> incoming) {
        UUID orderId = incoming.data().orderId();
        StockReservation reserva =
                reservations.lockByOrderId(orderId).orElseThrow(() -> new ReservationNotFoundException(orderId));
        // El motivo es el del cobro fallido, no uno genérico: order-service lo copia a
        // order.cancelled.v1, y "cancelada por PAYMENT_FAILED" no dice si fue la tarjeta o los fondos
        liberar(reserva, incoming.data().reason().name(), incoming);
    }

    /**
     * La saga de la orden venció (RF-11, ADR-016). Aquí, a diferencia del pago fallido, que no haya
     * reserva es un caso previsto: el vencimiento puede adelantar al {@code order.created.v1} si
     * este se quedó en un escalón de retry o con su publicación aplazada en el outbox. Entonces se
     * deja una lápida (una reserva liberada sin líneas) para que, cuando llegue, no aparte stock
     * para una orden cancelada.
     *
     * <p>Si este servicio estaba caído, la lápida no actúa: los dos eventos esperan en la misma
     * cola y llegan en orden, así que primero se reserva y después se libera. El stock vuelve, y
     * payment, que recibe el mismo vencimiento, no deja la orden cobrada: o no la cobra o devuelve
     * el cobro (ADR-017).
     *
     * <p>Si el {@code order.created.v1} se procesa a la vez en otro hilo, las dos transacciones
     * insertan la reserva de la misma orden y el {@code UNIQUE (order_id)} hace fallar a una. El
     * fallo es transitorio y su reintento encuentra la reserva de la otra: si ganó la lápida, la
     * reserva no se crea; si ganó la reserva, el timeout la libera.
     */
    @Transactional
    public void releaseOnTimeout(EventEnvelope<OrderTimedOutV1> incoming) {
        UUID orderId = incoming.data().orderId();
        Optional<StockReservation> reserva = reservations.lockByOrderId(orderId);
        if (reserva.isEmpty()) {
            reservations.save(StockReservation.closedBeforeReserving(orderId));
            // Sin evento: no se devolvió stock, y la orden ya se canceló al vencer desde PENDING
            log.info("La orden {} venció antes de reservar; queda una lápida para que no se reserve después", orderId);
            return;
        }
        liberar(reserva.get(), OrderTimedOutV1.REASON, incoming);
    }

    /**
     * Devuelve el stock de una reserva activa y avisa con {@code inventory.released.v1}. Si ya estaba
     * liberada no hace nada, sea cual sea el disparador: gana el primer motivo (ADR-015).
     */
    private void liberar(StockReservation reserva, String motivo, EventEnvelope<?> incoming) {
        UUID orderId = reserva.orderId();
        if (reserva.isReleased()) {
            log.info(
                    "La reserva {} de la orden {} ya estaba liberada; no se libera dos veces ({} ignorado)",
                    reserva.id(),
                    orderId,
                    motivo);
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
        append(incoming, orderId, new InventoryReleasedV1(orderId, liberada.id(), motivo));
        log.info("Reserva {} de la orden {} liberada por {}", liberada.id(), orderId, motivo);
    }

    /**
     * Encadena el evento de salida con el de entrada: la correlación es la de la saga y la
     * causación, el id del {@code payment.failed.v1} o del {@code order.timed_out.v1} que provocó
     * la liberación.
     */
    private void append(EventEnvelope<?> incoming, UUID orderId, InventoryReleasedV1 data) {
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
