package com.orderflow.order.infrastructure.web;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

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

/** RF-06: la misma Idempotency-Key devuelve la misma respuesta, nunca una segunda orden. */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "orderflow.outbox.publisher.enabled=false")
@Testcontainers
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class IdempotencyKeyIT {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:17-alpine");

    private final TestRestTemplate http;
    private final JdbcTemplate jdbc;

    IdempotencyKeyIT(TestRestTemplate http, JdbcTemplate jdbc) {
        this.http = http;
        this.jdbc = jdbc;
    }

    private static Map<String, Object> unCuerpo(String sku) {
        return Map.of(
                "customerId", "c0ffee00-0000-0000-0000-000000000001",
                "currency", "EUR",
                "lines", List.of(Map.of("sku", sku, "qty", 1, "unitPrice", 10.00)));
    }

    private ResponseEntity<String> post(String key, Map<String, Object> body) {
        HttpHeaders headers = new HttpHeaders();
        headers.add("Idempotency-Key", key);
        return http.exchange("/api/v1/orders", HttpMethod.POST, new HttpEntity<>(body, headers), String.class);
    }

    @Test
    void post_dosVecesConLaMismaClave_devuelveLaMismaRespuestaYNoCreaSegundaOrden() {
        String key = UUID.randomUUID().toString();
        long ordenesAntes = totalOrdenes();

        ResponseEntity<String> primera = post(key, unCuerpo("SKU-IDEM"));
        ResponseEntity<String> segunda = post(key, unCuerpo("SKU-IDEM"));

        assertThat(primera.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(segunda.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        // byte a byte la respuesta grabada, no una equivalente
        assertThat(segunda.getBody()).isEqualTo(primera.getBody());
        assertThat(totalOrdenes()).isEqualTo(ordenesAntes + 1);
    }

    @Test
    void post_mismaClaveConCuerpoDistinto_devuelve422SinCrearOrden() {
        String key = UUID.randomUUID().toString();
        long ordenesTrasPrimera;

        post(key, unCuerpo("SKU-A"));
        ordenesTrasPrimera = totalOrdenes();
        ResponseEntity<String> conflicto = post(key, unCuerpo("SKU-B"));

        assertThat(conflicto.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
        assertThat(totalOrdenes()).isEqualTo(ordenesTrasPrimera);
    }

    @Test
    void post_dosPeticionesSimultaneasConLaMismaClave_creaUnaSolaOrdenYRespondeIgual() throws Exception {
        // ejercita la rama DuplicateKeyException: ambas pasan el find() vacío y chocan en la PK
        String key = UUID.randomUUID().toString();
        Map<String, Object> cuerpo = unCuerpo("SKU-RACE");
        long ordenesAntes = totalOrdenes();

        CyclicBarrier barrera = new CyclicBarrier(2);
        Callable<ResponseEntity<String>> peticion = () -> {
            barrera.await(10, TimeUnit.SECONDS);
            return post(key, cuerpo);
        };
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<ResponseEntity<String>> f1 = pool.submit(peticion);
            Future<ResponseEntity<String>> f2 = pool.submit(peticion);
            ResponseEntity<String> r1 = f1.get(30, TimeUnit.SECONDS);
            ResponseEntity<String> r2 = f2.get(30, TimeUnit.SECONDS);

            assertThat(r1.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            assertThat(r2.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            assertThat(r2.getBody()).isEqualTo(r1.getBody());
        } finally {
            pool.shutdownNow();
        }
        assertThat(totalOrdenes()).isEqualTo(ordenesAntes + 1);
    }

    @Test
    void post_conHeaderIdempotencyKeyEnBlanco_devuelve400() {
        ResponseEntity<String> respuesta = post("   ", unCuerpo("SKU-B"));

        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void post_sinHeaderIdempotencyKey_devuelve400() {
        ResponseEntity<String> respuesta =
                http.exchange("/api/v1/orders", HttpMethod.POST, new HttpEntity<>(unCuerpo("SKU-X")), String.class);

        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void post_conClavesDistintas_creaOrdenesDistintas() {
        ResponseEntity<String> una = post(UUID.randomUUID().toString(), unCuerpo("SKU-N"));
        ResponseEntity<String> otra = post(UUID.randomUUID().toString(), unCuerpo("SKU-N"));

        assertThat(una.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(otra.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(otra.getBody()).isNotEqualTo(una.getBody());
    }

    @Test
    void post_conCuerpoInvalido_noGrabaLaClave() {
        String key = UUID.randomUUID().toString();
        Map<String, Object> invalido = Map.of("currency", "EUR", "lines", List.of());

        ResponseEntity<String> rechazo = post(key, invalido);
        // la clave no se quemó: el mismo key con un cuerpo ya válido funciona
        ResponseEntity<String> valida = post(key, unCuerpo("SKU-R"));

        assertThat(rechazo.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(valida.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    }

    private long totalOrdenes() {
        Long count = jdbc.queryForObject("SELECT count(*) FROM orders", Long.class);
        return count != null ? count : 0;
    }
}
