package com.orderflow.e2e;

import static com.orderflow.e2e.Invariantes.tipos;
import static com.orderflow.e2e.SagaDriver.LIMITE_SAGA;
import static com.orderflow.e2e.SagaDriver.entrada;
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.orderflow.events.InventoryReleasedV1;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.OrderCancelledV1;
import com.orderflow.events.OrderTimedOutV1;
import com.orderflow.events.PaymentRefundedV1;
import com.orderflow.events.PaymentSucceededV1;

/**
 * Caos (docs/PLAN.md §7.3) · RF-11 — payment-service está caído, la saga se queda parada en
 * {@code INVENTORY_RESERVED}, el timeout la compensa y la cancela. Cuando payment vuelve, la orden
 * no queda cobrada.
 *
 * <p>Es el primero de los tres casos que dejó abiertos ADR-016 y que cierra ADR-017. Al volver,
 * payment tiene en su cola la reserva y el vencimiento, en ese orden. Los procesan dos consumidores a
 * la vez y el cerrojo consultivo de la orden decide quién va primero, así que hay dos desenlaces
 * válidos:
 *
 * <ul>
 *   <li>el vencimiento gana el cerrojo: deja la lápida y la reserva ya no se cobra;
 *   <li>la reserva gana el cerrojo: se cobra, y el vencimiento devuelve el cobro con
 *       {@code payment.refunded.v1}.
 * </ul>
 *
 * El test acepta los dos porque los dos cumplen la garantía, y no depende de cuál ocurra: lo que
 * comprueba es que no queda ningún cobro sin devolver.
 *
 * <p>Payment se apaga de forma ordenada, no con un {@code kill -9} (ADR-018). Aquí no importa: el
 * escenario solo necesita que falte más tiempo que el umbral.
 */
@Tag("chaos")
class StalledSagaChaosIT {

    private static final int STOCK_INICIAL = 10;
    private static final int CANTIDAD = 2;
    private static final BigDecimal PRECIO = new BigDecimal("21.50");

    /** Más que el umbral de producción (2 min): la orden cuenta como parada en el próximo barrido. */
    private static final Duration PARADA = Duration.ofMinutes(3);

    /**
     * El job barre cada 30 s con la configuración de producción, y el primer barrido llega 30 s
     * después de arrancar. Con el margen para la compensación de inventario, 90 s.
     */
    private static final Duration HASTA_EL_BARRIDO = Duration.ofSeconds(90);

    private static OrderflowStack pila;
    private static SagaDriver saga;

    @BeforeAll
    static void levantarElSistema() {
        pila = OrderflowStack.levantada();
        saga = new SagaDriver(pila);
    }

    @AfterEach
    void restaurarLaPila() {
        // el resto de la suite necesita a payment vivo, haya fallado el test donde haya fallado
        pila.restaurar();
    }

    @Test
    void conPaymentCaido_elTimeoutCancelaLaOrdenYAlVolverPaymentNoLaDejaCobrada() {
        String sku = saga.sembrarStock(STOCK_INICIAL);
        Map<String, Integer> dlqAntes = saga.profundidadDeLasDlq();

        pila.detenerPayment();
        UUID orderId = saga.crearOrden(sku, CANTIDAD, PRECIO);
        saga.esperarEstado(orderId, "INVENTORY_RESERVED");

        saga.retrasarUltimaTransicion(orderId, PARADA);
        saga.esperarEstado(orderId, "CANCELLED", HASTA_EL_BARRIDO);

        // Desde INVENTORY_RESERVED el job no cancela: deja la orden en COMPENSATING, y CANCELLED lo
        // trae inventory.released.v1, que inventario escribe en la misma transacción en que libera.
        // Por eso, una vez en CANCELLED, la reserva y el stock se pueden mirar sin esperar
        JsonNode timeline = saga.timelineDe(orderId);
        assertThat(timeline)
                .as("la compensación por timeout, paso a paso: %s", timeline)
                .hasSize(3);
        assertThat(entrada(timeline, 1)).containsExactly(OrderTimedOutV1.TYPE, "INVENTORY_RESERVED", "COMPENSATING");
        assertThat(entrada(timeline, 2)).containsExactly(InventoryReleasedV1.TYPE, "COMPENSATING", "CANCELLED");

        // La compensación llega entera sin payment: inventario devuelve lo apartado
        JsonNode cancelado = saga.esperarPublicado(orderId, OrderCancelledV1.TYPE);
        assertThat(cancelado.get("data").get("reason").asText()).isEqualTo("SAGA_TIMEOUT");
        assertThat(saga.reservaDe(orderId)).containsEntry("status", "RELEASED");
        assertThat(saga.stockDe(sku))
                .as("el stock vuelve entero antes de que payment se entere de nada")
                .containsEntry("available", STOCK_INICIAL)
                .containsEntry("reserved", 0);

        pila.arrancarPayment();

        // Payment tiene que procesar las dos cosas que se le acumularon. Si no se espera a ambas,
        // "no hay cobro" podría significar solo que todavía no ha llegado a la reserva
        String reserva = messageIdDelEvento(saga.outboxDeInventory(orderId), InventoryReservedV1.TYPE);
        String vencimiento = messageIdDelEvento(saga.outboxDeOrder(orderId), OrderTimedOutV1.TYPE);
        Awaitility.await("payment procesa la reserva y el vencimiento que esperaban en su cola")
                .atMost(LIMITE_SAGA)
                .pollInterval(Duration.ofMillis(250))
                .until(() -> saga.paymentProceso(reserva) && saga.paymentProceso(vencimiento));

        assertThat(saga.paymentTieneLapida(orderId))
                .as("el vencimiento deja la lápida, haya cobro o no (ADR-017)")
                .isTrue();
        List<Map<String, Object>> cobros = saga.cobrosDe(orderId);
        assertThat(cobros)
                .as("la orden cancelada no queda cobrada: o no se cobró, o se devolvió")
                .allSatisfy(cobro -> assertThat(cobro.get("refund_id")).isNotNull());

        if (cobros.isEmpty()) {
            assertThat(tipos(saga.outboxDePayment(orderId)))
                    .as("ganó el vencimiento: ni cobro ni evento")
                    .isEmpty();
        } else {
            assertThat(cobros).singleElement().satisfies(cobro -> assertThat(cobro)
                    .containsEntry("status", "SUCCEEDED"));
            // Sin orden: si el cobro y el vencimiento caen en consumidores distintos, la transacción
            // del vencimiento puede empezar antes y esperar al cerrojo, y su fila sale primero
            assertThat(tipos(saga.outboxDePayment(orderId)))
                    .as("ganó la reserva: el cobro y su devolución, cada uno con su evento")
                    .containsExactlyInAnyOrder(PaymentSucceededV1.TYPE, PaymentRefundedV1.TYPE);
            Awaitility.await("la devolución sale del outbox de payment")
                    .atMost(LIMITE_SAGA)
                    .pollInterval(Duration.ofMillis(250))
                    .untilAsserted(() -> assertThat(saga.outboxDePayment(orderId))
                            .allSatisfy(
                                    fila -> assertThat(fila.get("published_at")).isNotNull()));
            // El cobro tardío llega a la saga y se ignora (ADR-011): la orden no revive
            Awaitility.await("la saga recibe el cobro tardío y lo ignora")
                    .atMost(LIMITE_SAGA)
                    .pollInterval(Duration.ofMillis(250))
                    .until(() -> ignoroElCobroTardio(saga.timelineDe(orderId)));
        }
        assertThat(saga.estadoDe(orderId)).isEqualTo("CANCELLED");
        assertThat(saga.stockDe(sku))
                .as("lo que haga payment al volver no toca el stock")
                .containsEntry("available", STOCK_INICIAL)
                .containsEntry("reserved", 0);
        assertThat(saga.profundidadDeLasDlq()).isEqualTo(dlqAntes);
    }

    private static String messageIdDelEvento(List<Map<String, Object>> outbox, String tipo) {
        return outbox.stream()
                .filter(fila -> tipo.equals(fila.get("event_type")))
                .map(SagaDriver::messageIdDe)
                .findFirst()
                .orElseThrow(() -> new AssertionError("No hay " + tipo + " en el outbox: " + tipos(outbox)));
    }

    private static boolean ignoroElCobroTardio(JsonNode timeline) {
        for (JsonNode linea : timeline) {
            if (PaymentSucceededV1.TYPE.equals(linea.get("eventType").asText())
                    && "IGNORED_OUT_OF_ORDER".equals(linea.get("outcome").asText())) {
                return true;
            }
        }
        return false;
    }
}
