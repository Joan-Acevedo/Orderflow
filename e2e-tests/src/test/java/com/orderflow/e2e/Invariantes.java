package com.orderflow.e2e;

import static com.orderflow.e2e.SagaDriver.LIMITE_RECUPERACION;
import static com.orderflow.e2e.SagaDriver.entrada;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.awaitility.Awaitility;

import com.fasterxml.jackson.databind.JsonNode;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.OrderConfirmedV1;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.events.PaymentSucceededV1;

/**
 * Lo que la suite de caos exige de cada orden cuando el sistema se ha recuperado (docs/PLAN.md
 * §7.3). Que llegue a CONFIRMED no basta: también llega si se cobra dos veces. Lo que se comprueba es
 * que el fallo no dejó un efecto perdido ni un efecto doble en ninguno de los tres servicios.
 *
 * <p>El broker puede entregar dos veces y el outbox puede publicar dos veces (at-least-once). Por eso
 * se cuentan los efectos y los eventos <b>escritos</b>, no los mensajes que circularon.
 */
final class Invariantes {

    private final SagaDriver saga;

    Invariantes(SagaDriver saga) {
        this.saga = saga;
    }

    /** La orden ya está en CONFIRMED: el llamador lo ha esperado con el plazo que le toque. */
    void confirmadaConUnSoloEfecto(UUID orderId) {
        // Que la orden esté confirmada no significa que los tres outbox hayan terminado. Si el broker
        // encoló un evento y cayó antes del confirm, la saga avanza con esa copia mientras la fila
        // espera su backoff (hasta un minuto) para publicarse otra vez. Se espera aquí a esa segunda
        // publicación: si no, el duplicado caería en el test siguiente y le descuadraría los contadores
        Awaitility.await("los tres outbox publican todo lo de la orden " + orderId)
                .atMost(LIMITE_RECUPERACION)
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> {
                    for (List<Map<String, Object>> outbox : List.of(
                            saga.outboxDeOrder(orderId),
                            saga.outboxDeInventory(orderId),
                            saga.outboxDePayment(orderId))) {
                        assertThat(outbox).allSatisfy(fila -> assertThat(fila.get("published_at"))
                                .isNotNull());
                    }
                });
        assertThat(saga.estadoDe(orderId)).isEqualTo("CONFIRMED");

        assertThat(saga.reservasDe(orderId))
                .as("inventario reservó una sola vez la orden %s", orderId)
                .singleElement()
                .satisfies(reserva -> assertThat(reserva).containsEntry("status", "RESERVED"));
        assertThat(saga.cobrosDe(orderId))
                .as("payment cobró una sola vez la orden %s, y nada la devolvió", orderId)
                .singleElement()
                .satisfies(cobro ->
                        assertThat(cobro).containsEntry("status", "SUCCEEDED").containsEntry("refund_id", null));

        // Un efecto doble también deja rastro aquí: cada efecto escribe su evento en la misma
        // transacción (invariante 1)
        assertThat(tipos(saga.outboxDeOrder(orderId))).containsExactly(OrderCreatedV1.TYPE, OrderConfirmedV1.TYPE);
        assertThat(tipos(saga.outboxDeInventory(orderId))).containsExactly(InventoryReservedV1.TYPE);
        assertThat(tipos(saga.outboxDePayment(orderId))).containsExactly(PaymentSucceededV1.TYPE);

        // Los mensajes repetidos los para processed_message antes de llegar a la saga: el timeline
        // no ve ni la reentrega ni la segunda publicación
        JsonNode timeline = saga.timelineDe(orderId);
        assertThat(timeline)
                .as("los dos pasos de la saga, aplicados una vez: %s", timeline)
                .hasSize(2);
        assertThat(entrada(timeline, 0)).containsExactly(InventoryReservedV1.TYPE, "PENDING", "INVENTORY_RESERVED");
        assertThat(entrada(timeline, 1)).containsExactly(PaymentSucceededV1.TYPE, "INVENTORY_RESERVED", "CONFIRMED");
    }

    static List<String> tipos(List<Map<String, Object>> outbox) {
        return outbox.stream().map(fila -> fila.get("event_type").toString()).toList();
    }
}
