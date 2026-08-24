package com.orderflow.order.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestConstructor;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.fasterxml.jackson.databind.JsonNode;
import com.orderflow.events.EventJson;

/**
 * RF-02 (lado escritura): POST /orders deja la orden Y su order.created.v1 en outbox_event
 * dentro de la misma transacción. La atomicidad ante caídas la prueba OutboxAtomicityTest
 * (tarea 1.8); aquí se verifica el cableado del servicio.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "orderflow.outbox.publisher.enabled=false")
@Testcontainers
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class OutboxAppendIT {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:17-alpine");

    private final TestRestTemplate http;
    private final JdbcTemplate jdbc;

    OutboxAppendIT(TestRestTemplate http, JdbcTemplate jdbc) {
        this.http = http;
        this.jdbc = jdbc;
    }

    private ResponseEntity<String> post(String key, Map<String, Object> body) {
        HttpHeaders headers = new HttpHeaders();
        headers.add("Idempotency-Key", key);
        return http.exchange("/api/v1/orders", HttpMethod.POST, new HttpEntity<>(body, headers), String.class);
    }

    private static Map<String, Object> unCuerpo() {
        return Map.of(
                "customerId", UUID.randomUUID().toString(),
                "currency", "EUR",
                "lines", List.of(Map.of("sku", "SKU-OUT", "qty", 2, "unitPrice", 15.50)));
    }

    @Test
    void post_deUnaOrden_dejaElEventoEnElOutboxConLaMismaCorrelacion() throws Exception {
        long antes = totalOutbox();

        ResponseEntity<String> respuesta = post(UUID.randomUUID().toString(), unCuerpo());
        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        String orderId =
                EventJson.mapper().readTree(respuesta.getBody()).get("id").asText();

        assertThat(totalOutbox()).isEqualTo(antes + 1);
        Map<String, Object> fila = jdbc.queryForMap(
                "SELECT event_type, aggregate_id, payload::text AS payload, published_at "
                        + "FROM outbox_event WHERE aggregate_id = ?",
                orderId);
        assertThat(fila.get("event_type")).isEqualTo("order.created.v1");
        assertThat(fila.get("published_at")).isNull();

        JsonNode payload = EventJson.mapper().readTree(fila.get("payload").toString());
        assertThat(payload.get("type").asText()).isEqualTo("order.created.v1");
        assertThat(payload.get("data").get("orderId").asText()).isEqualTo(orderId);
        assertThat(payload.get("data").get("totalAmount").decimalValue()).isEqualByComparingTo("31.00");
        // el primer evento de la saga se correlaciona consigo mismo…
        assertThat(payload.get("correlationid").asText())
                .isEqualTo(payload.get("id").asText());
        // …y la orden guarda ESA correlación para toda la saga
        String correlacionOrden =
                jdbc.queryForObject("SELECT correlation_id FROM orders WHERE id = ?::uuid", String.class, orderId);
        assertThat(correlacionOrden).isEqualTo(payload.get("correlationid").asText());
    }

    @Test
    void post_replayPorIdempotencia_noEscribeUnSegundoEvento() {
        String key = UUID.randomUUID().toString();
        Map<String, Object> cuerpo = unCuerpo();

        post(key, cuerpo);
        long trasPrimera = totalOutbox();
        post(key, cuerpo);

        assertThat(totalOutbox()).isEqualTo(trasPrimera);
    }

    @Test
    void post_rechazadoPorValidacion_noEscribeEventoNiOrden() {
        long outboxAntes = totalOutbox();
        Map<String, Object> invalido = Map.of(
                "customerId", UUID.randomUUID().toString(),
                "currency", "EUR",
                "lines", List.of());

        ResponseEntity<String> respuesta = post(UUID.randomUUID().toString(), invalido);

        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(totalOutbox()).isEqualTo(outboxAntes);
    }

    private long totalOutbox() {
        Long n = jdbc.queryForObject("SELECT count(*) FROM outbox_event", Long.class);
        return n != null ? n : 0;
    }
}
