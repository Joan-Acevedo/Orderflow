package com.orderflow.order.infrastructure.web;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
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
import org.springframework.test.context.TestConstructor;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** RF-01: POST crea la orden en PENDING con el total calculado; GET la devuelve. */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        // sin broker en este IT: el mecanismo de publicación tiene sus propios tests
        properties = "orderflow.outbox.publisher.enabled=false")
@Testcontainers
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class OrderControllerIT {

    @Container
    @ServiceConnection
    // static: un solo Postgres compartido por todos los tests de la clase (invariante 6: real, no H2)
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:17-alpine");

    private final TestRestTemplate http;

    OrderControllerIT(TestRestTemplate http) {
        this.http = http;
    }

    private static Map<String, Object> unaOrdenValida() {
        return Map.of(
                "customerId", UUID.randomUUID().toString(),
                "currency", "EUR",
                "lines",
                        List.of(
                                Map.of("sku", "SKU-1", "qty", 2, "unitPrice", 29.99),
                                Map.of("sku", "SKU-2", "qty", 1, "unitPrice", 10.00)));
    }

    // POST con una Idempotency-Key nueva: aquí se prueba el recurso, no la idempotencia
    // (esa tiene su propio IT).
    private <T> ResponseEntity<T> post(Map<String, Object> body, Class<T> responseType) {
        HttpHeaders headers = new HttpHeaders();
        headers.add("Idempotency-Key", UUID.randomUUID().toString());
        return http.exchange("/api/v1/orders", HttpMethod.POST, new HttpEntity<>(body, headers), responseType);
    }

    @Test
    void post_conOrdenValida_devuelve201ConPendingYTotalCalculado() {
        ResponseEntity<OrderResponse> respuesta = post(unaOrdenValida(), OrderResponse.class);

        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(respuesta.getHeaders().getLocation()).isNotNull();
        OrderResponse body = respuesta.getBody();
        assertThat(body).isNotNull();
        assertThat(body.status()).isEqualTo("PENDING");
        assertThat(body.totalAmount()).isEqualByComparingTo(new BigDecimal("69.98"));
        assertThat(body.lines()).hasSize(2);
    }

    @Test
    void get_deUnaOrdenCreada_devuelveLaMismaOrden() {
        OrderResponse creada = post(unaOrdenValida(), OrderResponse.class).getBody();

        ResponseEntity<OrderResponse> respuesta =
                http.getForEntity("/api/v1/orders/" + creada.id(), OrderResponse.class);

        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(respuesta.getBody().id()).isEqualTo(creada.id());
        assertThat(respuesta.getBody().totalAmount()).isEqualByComparingTo(creada.totalAmount());
    }

    @Test
    void get_deUnaOrdenInexistente_devuelve404() {
        ResponseEntity<String> respuesta = http.getForEntity("/api/v1/orders/" + UUID.randomUUID(), String.class);

        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void post_sinLineas_devuelve400() {
        Map<String, Object> sinLineas = Map.of(
                "customerId", UUID.randomUUID().toString(),
                "currency", "EUR",
                "lines", List.of());

        ResponseEntity<String> respuesta = post(sinLineas, String.class);

        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void post_conQtyNegativo_devuelve400() {
        Map<String, Object> qtyNegativo = Map.of(
                "customerId", UUID.randomUUID().toString(),
                "currency", "EUR",
                "lines", List.of(Map.of("sku", "SKU-1", "qty", -1, "unitPrice", 5.00)));

        ResponseEntity<String> respuesta = post(qtyNegativo, String.class);

        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void post_conMonedaEnMinusculas_devuelve400() {
        Map<String, Object> monedaMala = Map.of(
                "customerId", UUID.randomUUID().toString(),
                "currency", "eur",
                "lines", List.of(Map.of("sku", "SKU-1", "qty", 1, "unitPrice", 5.00)));

        ResponseEntity<String> respuesta = post(monedaMala, String.class);

        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }
}
