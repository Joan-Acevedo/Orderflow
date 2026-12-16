package com.orderflow.messaging.listener;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchRuntimeException;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpConnectException;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.InvalidDataAccessApiUsageException;
import org.springframework.dao.QueryTimeoutException;

import com.orderflow.events.EventJson;
import com.orderflow.events.OrderCreatedV1;
import com.orderflow.messaging.listener.ProcessingOutcome.Permanent;
import com.orderflow.messaging.listener.ProcessingOutcome.Transient;

/**
 * Qué fallos se reintentan y cuáles no (RF-07, ADR-010). Los de JSON se provocan con el lector
 * real de eventos y no fabricando la excepción: lo que hay que vigilar es que el envoltorio que
 * pone {@link EventJson} no esconda la causa al clasificador.
 */
class ErrorClassifierTest {

    private final ErrorClassifier classifier = new ErrorClassifier();

    private static RuntimeException falloAlLeer(String json) {
        return catchRuntimeException(() -> EventJson.readEnvelope(json, OrderCreatedV1.class));
    }

    // ---------- permanentes ----------

    @Test
    void classify_conJsonMalformado_esPermanente() {
        RuntimeException error = falloAlLeer("{\"id\": ");

        assertThat(classifier.classify(error)).isInstanceOf(Permanent.class);
    }

    @Test
    void classify_conUnCuerpoJsonNull_esPermanente() {
        // "null" es JSON válido y Jackson lo lee sin quejarse: si el lector no lo rechaza, el
        // fallo sale más tarde como un NullPointerException y pasaría por transitorio
        RuntimeException error = falloAlLeer("null");

        assertThat(error).as("leer un sobre nulo tiene que fallar").isNotNull();
        assertThat(classifier.classify(error)).isInstanceOf(Permanent.class);
    }

    @Test
    void classify_conJsonValidoQueIncumpleElContrato_esPermanente() {
        // se lee como JSON, pero el record rechaza una orden sin líneas
        String sinLineas = """
                {"specversion":"1.0","id":"01J","source":"/test","type":"order.created.v1",
                 "time":"2026-12-15T10:00:00Z","correlationid":"01J",
                 "data":{"orderId":"7f1f0b0e-3d0c-4c43-9d8e-0a3a3f1b2c4d",
                         "customerId":"7f1f0b0e-3d0c-4c43-9d8e-0a3a3f1b2c4e",
                         "lines":[],"totalAmount":10.00,"currency":"EUR"}}
                """;

        RuntimeException error = falloAlLeer(sinLineas);

        assertThat(error).rootCause().hasMessage("Una orden tiene al menos una línea");
        assertThat(classifier.classify(error)).isInstanceOf(Permanent.class);
    }

    @Test
    void classify_conUnArgumentoInvalido_esPermanente() {
        // así falla el IdempotentHandler con un mensaje sin message_id
        assertThat(classifier.classify(new IllegalArgumentException("sin message_id")))
                .isInstanceOf(Permanent.class);
    }

    @Test
    void classify_conLaCausaPermanenteEnvueltaPorSpring_esPermanente() {
        // Spring traduce así el IllegalArgumentException que sale de un repositorio JPA
        RuntimeException envuelta = new InvalidDataAccessApiUsageException(
                "traducida por el repositorio", new IllegalArgumentException("id nulo"));

        assertThat(classifier.classify(envuelta)).isInstanceOf(Permanent.class);
    }

    @Test
    void classify_conLaExcepcionPermanenteDelConsumidor_esPermanente() {
        assertThat(classifier.classify(new PermanentProcessingException("tipo desconocido")))
                .isInstanceOf(Permanent.class);
    }

    // ---------- transitorios ----------

    @Test
    void classify_conFallosDeInfraestructura_esTransitorio() {
        assertThat(classifier.classify(new CannotAcquireLockException("fila bloqueada")))
                .isInstanceOf(Transient.class);
        assertThat(classifier.classify(new QueryTimeoutException("consulta lenta")))
                .isInstanceOf(Transient.class);
        assertThat(classifier.classify(new AmqpConnectException(new java.net.ConnectException("broker caído"))))
                .isInstanceOf(Transient.class);
    }

    @Test
    void classify_conUnaClaveDuplicada_esTransitorio() {
        // dos entregas de la misma orden con distinto message_id: al reintentar, el servicio ve
        // que la fila ya existe y hace ack. En la DLQ se quedaría parada sin motivo
        assertThat(classifier.classify(new DuplicateKeyException("stock_reservation_order_id_key")))
                .isInstanceOf(Transient.class);
    }

    @Test
    void classify_conUnaExcepcionQueNadiePrevio_esTransitorio() {
        // ante la duda se reintenta: sobra espera, pero no deja una orden parada
        assertThat(classifier.classify(new IllegalStateException("quién sabe"))).isInstanceOf(Transient.class);
    }

    // ---------- la causa y los ciclos ----------

    @Test
    void classify_conservaLaExcepcionOriginalYNoLaCausaQueDecidio() {
        RuntimeException original =
                new InvalidDataAccessApiUsageException("externa", new IllegalArgumentException("interna"));

        // el diagnóstico necesita el stacktrace completo, no solo el último eslabón
        assertThat(classifier.classify(original)).isEqualTo(new Permanent(original));
    }

    @Test
    void classify_conUnCicloEnLaCadenaDeCausas_termina() {
        RuntimeException a = new IllegalStateException("a");
        RuntimeException b = new IllegalStateException("b", a);
        a.initCause(b);

        // preemptivo: sin la protección contra ciclos esto no falla, se cuelga, y con él el build
        ProcessingOutcome resultado = assertTimeoutPreemptively(Duration.ofSeconds(2), () -> classifier.classify(a));

        assertThat(resultado).isInstanceOf(Transient.class);
    }
}
