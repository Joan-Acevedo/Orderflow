package com.orderflow.e2e;

import static com.orderflow.e2e.SagaDriver.correlaciones;
import static com.orderflow.e2e.SagaDriver.entrada;
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import com.fasterxml.jackson.databind.JsonNode;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.OrderConfirmedV1;
import com.orderflow.events.PaymentSucceededV1;

/**
 * El flujo feliz completo (tarea 2.7, RNF-03): un POST y la orden llega sola a CONFIRMED
 * atravesando tres servicios que solo se hablan por eventos.
 *
 * <p>Prueba el sistema y no una pieza. Los tests por servicio ya cubren cada tramo con eventos
 * publicados a mano; lo que ninguno puede demostrar es que los tramos ENCAJAN: que la routing key
 * que emite inventario es la que tiene enlazada la cola de pagos, que el JSON que serializa un
 * servicio lo deserializa el siguiente, y que el importe viaja intacto desde el POST hasta el
 * gateway. Eso es lo que se rompe al integrar y lo que este test vigila. Su pareja para el camino
 * de fallo es {@link CompensationIT}.
 */
class HappyPathIT {

    private static final int STOCK_INICIAL = 25;
    private static final int CANTIDAD = 2;

    /**
     * 2 × 21.50 = 43.00, que no casa con ninguna regla del simulador (docs/PLAN.md §5.3): no acaba
     * en .13, .99 ni .77, ni pasa de 5000. Por eso el gateway autoriza.
     */
    private static final BigDecimal PRECIO_UNITARIO = new BigDecimal("21.50");

    private static final BigDecimal TOTAL = new BigDecimal("43.00");

    private static OrderflowStack pila;
    private static SagaDriver saga;

    @BeforeAll
    static void levantarElSistema() {
        pila = OrderflowStack.levantada();
        saga = new SagaDriver(pila);
    }

    @Test
    void unPostDeOrden_conStockYPagoAutorizado_llegaAConfirmedAtravesandoLosTresServicios() {
        String sku = saga.sembrarStock(STOCK_INICIAL);
        Map<String, Integer> dlqAntes = saga.profundidadDeLasDlq();

        UUID orderId = saga.crearOrden(sku, CANTIDAD, PRECIO_UNITARIO);

        saga.esperarEstado(orderId, "CONFIRMED");

        assertThat(saga.reservaDe(orderId))
                .as("inventory-service reservó el stock al consumir order.created.v1")
                .containsEntry("status", "RESERVED");
        assertThat(saga.stockDe(sku))
                .as("la reserva descontó de disponible y apartó lo reservado")
                .containsEntry("available", STOCK_INICIAL - CANTIDAD)
                .containsEntry("reserved", CANTIDAD);

        Map<String, Object> cobro = saga.cobroDe(orderId);
        assertThat(cobro).containsEntry("status", "SUCCEEDED");
        assertThat((BigDecimal) cobro.get("amount"))
                .as("el importe llegó intacto del POST al gateway, pasando por inventario")
                .isEqualByComparingTo(TOTAL);

        // El fan-out (RF-13): notification-service avisa de la entrada y de la confirmación sin que
        // ningún productor sepa que existe, y con el importe que salió del POST
        Map<String, String> avisos = saga.esperarAvisos(orderId, "received", "confirmed");
        assertThat(avisos.get("Order " + orderId + " received")).contains("Total: 43.00 EUR");

        // Contra la línea base, no contra cero: las colas son durables y compartidas por toda la
        // JVM, y el Sprint 3 traerá tests que mandan mensajes a la DLQ a propósito. Exigir cero
        // haría que este test pasara o fallara según el orden en que JUnit ejecute las clases.
        assertThat(saga.profundidadDeLasDlq())
                .as("ningún mensaje del flujo feliz acabó en una DLQ")
                .isEqualTo(dlqAntes);
    }

    @Test
    void unaOrdenConfirmada_dejaElTimelineCompletoYUnaSolaCorrelacionParaTodaLaSaga() {
        String sku = saga.sembrarStock(STOCK_INICIAL);

        UUID orderId = saga.crearOrden(sku, CANTIDAD, PRECIO_UNITARIO);
        saga.esperarEstado(orderId, "CONFIRMED");

        JsonNode timeline = saga.timelineDe(orderId);
        assertThat(timeline)
                .as("los dos eventos que mueven la orden, en orden y aplicados: %s", timeline)
                .hasSize(2);
        assertThat(entrada(timeline, 0)).containsExactly(InventoryReservedV1.TYPE, "PENDING", "INVENTORY_RESERVED");
        assertThat(entrada(timeline, 1)).containsExactly(PaymentSucceededV1.TYPE, "INVENTORY_RESERVED", "CONFIRMED");

        // La correlación es el hilo que permite seguir una orden por Jaeger y por el timeline.
        // Cada servicio la copia del evento que consume al que emite (ADR-009); si alguno la
        // perdiera, la saga seguiría funcionando y la traza quedaría partida en tres — un fallo
        // que solo se ve mirando los tres servicios juntos, o sea, aquí.
        assertThat(correlaciones(timeline))
                .as("un solo correlationid en toda la saga")
                .containsOnly(saga.correlacionDe(orderId));

        // El estado terminal produce su evento y el publicador lo saca de verdad: sin esto,
        // "CONFIRMED" sería un estado que nadie fuera de order-service llega a enterarse.
        saga.esperarPublicado(orderId, OrderConfirmedV1.TYPE);
    }

    /**
     * Esto no prueba OrderFlow: prueba la premisa sobre la que descansan los e2e. Si los tres
     * servicios pudieran entrar en la base de los otros, "la orden llegó a CONFIRMED" dejaría de
     * ser evidencia de que los eventos viajaron por el broker, y el e2e pasaría en verde con el
     * invariante 5 roto. Una línea que impide que la afirmación del javadoc de
     * {@link OrderflowStack} se pudra en silencio.
     */
    @Test
    void cadaServicio_soloPuedeConectarseASuPropiaBase() {
        assertThat(puedeConectarse(pila.inventoryDb(), "e2e_payment")).isFalse();
        assertThat(puedeConectarse(pila.paymentDb(), "e2e_order")).isFalse();
        assertThat(puedeConectarse(pila.orderDb(), "e2e_inventory")).isFalse();
        assertThat(puedeConectarse(pila.notificationDb(), "e2e_order")).isFalse();
        assertThat(puedeConectarse(pila.orderDb(), "e2e_notification")).isFalse();
        // Y el control positivo: si nadie pudiera conectarse a nada, lo de arriba pasaría igual
        // y no querría decir nada.
        assertThat(puedeConectarse(pila.orderDb(), "e2e_order")).isTrue();
    }

    private static boolean puedeConectarse(JdbcTemplate comoElServicio, String base) {
        return Boolean.TRUE.equals(comoElServicio.queryForObject(
                "SELECT has_database_privilege(current_user, ?, 'CONNECT')", Boolean.class, base));
    }
}
