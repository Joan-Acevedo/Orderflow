package com.orderflow.order.infrastructure;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestConstructor;

import com.orderflow.events.EventJson;
import com.orderflow.testing.AbstractIntegrationTest;
import com.orderflow.testing.AmqpProbe;
import com.orderflow.testing.ContainerLifecycle;
import com.orderflow.testing.OutboxProbe;

/**
 * RNF-01 · RF-02 — la garantía que sostiene el repo: la orden y su evento son atómicos.
 *
 * <p>Con el broker PARADO se crea una orden: el POST responde 201 —el cliente no depende de
 * RabbitMQ— y el evento queda pendiente en el outbox, nunca perdido. Al levantar el broker, el
 * publicador drena solo, sin intervención.
 *
 * <p>El caso contrario también se prueba: si la transacción de negocio falla, no queda evento
 * huérfano. Esas dos direcciones juntas son la atomicidad.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "orderflow.outbox.publisher.enabled=true",
            "orderflow.outbox.publisher.poll-interval=200ms",
            // el backoff real es exponencial; acotarlo mantiene el test rápido sin falsearlo
            "orderflow.outbox.max-backoff=2s"
        })
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
// Sin esto, el contexto queda cacheado hasta el fin de la JVM y su OutboxPublisherScheduler
// (hilo daemon propio, cada 200 ms) sigue drenando la MISMA base de datos durante el resto de
// la suite: el publisher.enabled=false de las otras clases dejaría de significar nada y sus
// aserciones sobre published_at pasarían a depender del orden de ejecución.
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class OutboxAtomicityIT extends AbstractIntegrationTest {

    private static final String COLA_QUE_ESCUCHA_ORDER_CREATED = "q.notification.order";
    private static final Duration ESPERA_MAXIMA = Duration.ofSeconds(60);

    private final TestRestTemplate http;
    private final OutboxProbe outbox;
    private final AmqpProbe amqp;

    OutboxAtomicityIT(TestRestTemplate http, RabbitTemplate rabbit, JdbcTemplate jdbc) {
        this.http = http;
        this.outbox = new OutboxProbe(jdbc);
        this.amqp = new AmqpProbe(rabbit);
    }

    @AfterEach
    void dejarElBrokerArriba() {
        // los contenedores son static y compartidos: devolverlos como estaban no es opcional
        ContainerLifecycle.start(RABBITMQ);
    }

    @Test
    void crearUnaOrden_conElBrokerCaido_persisteLaOrdenYDejaElEventoPendiente() {
        ContainerLifecycle.stop(RABBITMQ);

        ResponseEntity<String> respuesta = post(unCuerpo());

        // el cliente obtiene su orden: la creación no depende del broker
        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        String orderId = idDe(respuesta);
        assertThat(outbox.pendingOf(orderId))
                .as("el evento debe estar guardado y pendiente, no perdido")
                .isEqualTo(1);
    }

    @Test
    void alVolverElBroker_elOutboxDrenaSoloYElEventoLlegaAlExchange() {
        amqp.purge(COLA_QUE_ESCUCHA_ORDER_CREATED);
        ContainerLifecycle.stop(RABBITMQ);
        String orderId = idDe(post(unCuerpo()));
        assertThat(outbox.pendingOf(orderId)).isEqualTo(1);

        ContainerLifecycle.start(RABBITMQ);

        // nadie reintenta a mano: el publicador lo hace solo cuando el broker vuelve
        outbox.awaitPublished(orderId, ESPERA_MAXIMA);
        // se busca EL evento de esta orden: al volver el broker se drena todo lo pendiente,
        // incluidas las filas que dejaron otras clases de la suite
        Message entregado = amqp.awaitMessageContaining(COLA_QUE_ESCUCHA_ORDER_CREATED, orderId, ESPERA_MAXIMA);
        assertThat(entregado.getMessageProperties().getType()).isEqualTo("order.created.v1");
    }

    @Test
    void unaOrdenRechazada_noDejaEventoHuerfano() {
        // Se cuenta el TOTAL de filas, no las pendientes: el publicador de esta misma clase
        // corre en paralelo y solo hace UPDATE, así que el total es estable y el número de
        // pendientes no. Tampoco se para el broker: nada de lo que se asevera aquí lo involucra.
        long filasAntes = outbox.countAll();
        Map<String, Object> invalido =
                Map.of("customerId", UUID.randomUUID().toString(), "currency", "EUR", "lines", List.of());

        ResponseEntity<String> respuesta = post(invalido);

        assertThat(respuesta.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        // la otra dirección de la atomicidad: sin orden tampoco hay evento
        assertThat(outbox.countAll()).isEqualTo(filasAntes);
    }

    private ResponseEntity<String> post(Map<String, Object> cuerpo) {
        HttpHeaders headers = new HttpHeaders();
        headers.add("Idempotency-Key", UUID.randomUUID().toString());
        return http.exchange("/api/v1/orders", HttpMethod.POST, new HttpEntity<>(cuerpo, headers), String.class);
    }

    private static Map<String, Object> unCuerpo() {
        return Map.of(
                "customerId", UUID.randomUUID().toString(),
                "currency", "EUR",
                "lines", List.of(Map.of("sku", "SKU-ATOM", "qty", 1, "unitPrice", 12.34)));
    }

    private static String idDe(ResponseEntity<String> respuesta) {
        try {
            return EventJson.mapper().readTree(respuesta.getBody()).get("id").asText();
        } catch (Exception e) {
            throw new IllegalStateException("respuesta sin id: " + respuesta.getBody(), e);
        }
    }
}
