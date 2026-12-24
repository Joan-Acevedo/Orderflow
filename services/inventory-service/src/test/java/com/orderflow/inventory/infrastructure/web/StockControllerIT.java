package com.orderflow.inventory.infrastructure.web;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestConstructor;

import com.orderflow.events.EventEnvelope;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.events.PaymentFailedV1;
import com.orderflow.inventory.application.ReleaseStockService;
import com.orderflow.inventory.application.ReserveStockService;
import com.orderflow.testing.AbstractIntegrationTest;

/**
 * RF-14 (ADR-027): el stock se lee por HTTP, y la lectura refleja la reserva y su compensación.
 *
 * <p>La reserva y la liberación se hacen con sus casos de uso y no por la cola: el camino por
 * RabbitMQ ya lo cubren {@code InventoryReservationIT} y {@code StockReleaseIT}.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "orderflow.outbox.publisher.enabled=false")
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class StockControllerIT extends AbstractIntegrationTest {

    private final TestRestTemplate http;
    private final JdbcTemplate jdbc;
    private final ReserveStockService reservar;
    private final ReleaseStockService liberar;

    StockControllerIT(
            TestRestTemplate http, JdbcTemplate jdbc, ReserveStockService reservar, ReleaseStockService liberar) {
        this.http = http;
        this.jdbc = jdbc;
        this.reservar = reservar;
        this.liberar = liberar;
    }

    @Test
    void list_conVariosSku_losDevuelveOrdenadosConDisponibleYReservado() {
        // Insertados al revés: sin ORDER BY, Postgres tiende a devolverlos en el orden de inserción
        String prefijo = "IT-" + UUID.randomUUID();
        insertar(prefijo + "-B", 5, 2);
        insertar(prefijo + "-A", 10, 0);

        List<Map<String, Object>> stock = pedirStock().stream()
                .filter(item -> item.get("sku").toString().startsWith(prefijo))
                .toList();

        assertThat(stock)
                .containsExactly(
                        Map.of("sku", prefijo + "-A", "available", 10, "reserved", 0),
                        Map.of("sku", prefijo + "-B", "available", 5, "reserved", 2));
    }

    @Test
    void list_trasReservarYLiberar_reflejaElStockApartadoYDevuelto() {
        String sku = "IT-" + UUID.randomUUID();
        insertar(sku, 10, 0);
        UUID orderId = UUID.randomUUID();
        EventEnvelope<OrderCreatedV1> orden = EventEnvelope.of(
                "/orderflow/test",
                "order/" + orderId,
                new OrderCreatedV1(
                        orderId,
                        UUID.randomUUID(),
                        List.of(new OrderCreatedV1.Line(sku, 3, new BigDecimal("19.13"))),
                        new BigDecimal("57.39"),
                        "EUR"),
                null,
                null);

        reservar.reserve(orden);
        assertThat(stockDe(sku)).isEqualTo(Map.of("sku", sku, "available", 7, "reserved", 3));

        liberar.release(EventEnvelope.of(
                "/orderflow/test",
                "order/" + orderId,
                new PaymentFailedV1(orderId, PaymentFailedV1.Reason.CARD_DECLINED, false),
                orden.correlationId(),
                orden.id()));
        assertThat(stockDe(sku)).isEqualTo(Map.of("sku", sku, "available", 10, "reserved", 0));
    }

    private void insertar(String sku, int disponible, int reservado) {
        jdbc.update("INSERT INTO stock_item (sku, available, reserved) VALUES (?, ?, ?)", sku, disponible, reservado);
    }

    private Map<String, Object> stockDe(String sku) {
        return pedirStock().stream()
                .filter(item -> sku.equals(item.get("sku")))
                .findFirst()
                .orElseThrow(() -> new AssertionError("la respuesta no trae " + sku));
    }

    private List<Map<String, Object>> pedirStock() {
        ResponseEntity<String> cruda = http.getForEntity("/api/v1/stock", String.class);
        assertThat(cruda.getStatusCode())
                .as("GET /api/v1/stock: %s", cruda.getBody())
                .isEqualTo(HttpStatus.OK);
        return http.exchange(
                        "/api/v1/stock",
                        HttpMethod.GET,
                        null,
                        new ParameterizedTypeReference<List<Map<String, Object>>>() {})
                .getBody();
    }
}
