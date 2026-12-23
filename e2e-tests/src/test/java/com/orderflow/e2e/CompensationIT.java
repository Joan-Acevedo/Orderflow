package com.orderflow.e2e;

import static com.orderflow.e2e.SagaDriver.correlaciones;
import static com.orderflow.e2e.SagaDriver.entrada;
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.orderflow.events.InventoryReleasedV1;
import com.orderflow.events.InventoryReservedV1;
import com.orderflow.events.OrderCancelledV1;
import com.orderflow.events.PaymentFailedV1;

/**
 * La compensación completa (tarea 3.6, RF-09) y uno de los cinco tests que sostienen el repo
 * (docs/PLAN.md §7.2). Se rechaza el cobro y el sistema deshace solo lo que había hecho: el stock
 * apartado vuelve a su valor inicial y la orden queda CANCELLED con el motivo del rechazo, en
 * menos de 30 s (RNF-03).
 *
 * <p>Cada tramo ya tiene su test por servicio con eventos publicados a mano ({@code
 * StockReleaseIT} en inventario, {@code OrderTimelineIT} en órdenes). Aquí se prueba que encajan:
 * que {@code payment.failed.v1} llega a las DOS colas que lo escuchan, que la saga entiende la
 * liberación que emite inventario, y que el motivo viaja desde el gateway hasta
 * {@code order.cancelled.v1} atravesando los tres servicios (ADR-015).
 */
class CompensationIT {

    private static final int STOCK_INICIAL = 25;
    private static final int CANTIDAD = 3;

    /**
     * 3 × 7.71 = 23.13. Acaba en .13, que es la regla del simulador para CARD_DECLINED
     * (docs/PLAN.md §5.3): un rechazo permanente, que se paga una vez y no pasa por los escalones
     * de retry. Un GATEWAY_TIMEOUT no serviría aquí: se reintenta y no emite payment.failed.v1
     * (ADR-010).
     */
    private static final BigDecimal PRECIO_UNITARIO = new BigDecimal("7.71");

    private static SagaDriver saga;

    @BeforeAll
    static void levantarElSistema() {
        saga = new SagaDriver(OrderflowStack.levantada());
    }

    @Test
    void unCobroRechazado_devuelveElStockYCancelaLaOrdenConElMotivoDelRechazo() {
        String sku = saga.sembrarStock(STOCK_INICIAL);
        Map<String, Integer> dlqAntes = saga.profundidadDeLasDlq();

        UUID orderId = saga.crearOrden(sku, CANTIDAD, PRECIO_UNITARIO);

        saga.esperarEstado(orderId, "CANCELLED");

        assertThat(saga.cobroDe(orderId))
                .as("payment-service rechazó el cobro por el importe")
                .containsEntry("status", "FAILED")
                .containsEntry("failure_reason", "CARD_DECLINED");
        assertThat(saga.stockDe(sku))
                .as("el stock vuelve a su valor inicial: nada apartado, nada perdido")
                .containsEntry("available", STOCK_INICIAL)
                .containsEntry("reserved", 0);
        assertThat(saga.reservaDe(orderId))
                .as("la reserva no se borra: queda liberada, y es lo que hace idempotente la compensación")
                .containsEntry("status", "RELEASED");

        // El estado terminal sale del sistema con su motivo. "Cancelada" a secas no le sirve a
        // nadie: el motivo viene del gateway y lo copia inventario al liberar.
        JsonNode cancelado = saga.esperarPublicado(orderId, OrderCancelledV1.TYPE);
        assertThat(cancelado.get("data").get("reason").asText()).isEqualTo("CARD_DECLINED");

        // Y llega al cliente (RF-13): el motivo atraviesa también notification-service
        Map<String, String> avisos = saga.esperarAvisos(orderId, "received", "cancelled");
        assertThat(avisos.get("Order " + orderId + " cancelled")).contains("Reason: CARD_DECLINED");

        // Un rechazo de tarjeta es un desenlace de negocio, no un fallo de mensajería
        assertThat(saga.profundidadDeLasDlq())
                .as("ningún mensaje de la compensación acabó en una DLQ")
                .isEqualTo(dlqAntes);
    }

    @Test
    void unaOrdenCompensada_dejaLosTresPasosEnElTimelineYUnaSolaCorrelacion() {
        String sku = saga.sembrarStock(STOCK_INICIAL);

        UUID orderId = saga.crearOrden(sku, CANTIDAD, PRECIO_UNITARIO);
        saga.esperarEstado(orderId, "CANCELLED");

        // COMPENSATING aparece en medio: la orden no se cierra al saber que el cobro falló, sino
        // cuando inventario confirma que el stock volvió. Si se cancelara antes, una liberación
        // perdida dejaría stock apartado para una orden que ya nadie mira.
        JsonNode timeline = saga.timelineDe(orderId);
        assertThat(timeline)
                .as("los tres eventos que mueven la orden, en orden y aplicados: %s", timeline)
                .hasSize(3);
        assertThat(entrada(timeline, 0)).containsExactly(InventoryReservedV1.TYPE, "PENDING", "INVENTORY_RESERVED");
        assertThat(entrada(timeline, 1)).containsExactly(PaymentFailedV1.TYPE, "INVENTORY_RESERVED", "COMPENSATING");
        assertThat(entrada(timeline, 2)).containsExactly(InventoryReleasedV1.TYPE, "COMPENSATING", "CANCELLED");

        // La liberación la emite inventario a partir del pago fallido: si no copiara la correlación,
        // la compensación aparecería en Jaeger como una traza suelta
        assertThat(correlaciones(timeline))
                .as("un solo correlationid en toda la saga, compensación incluida")
                .containsOnly(saga.correlacionDe(orderId));
    }
}
