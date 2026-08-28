package com.orderflow.messaging.idempotency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestConstructor;

import com.orderflow.events.Ulid;
import com.orderflow.testing.AbstractIntegrationTest;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * RF-06 / invariante 2: la marca en processed_message y el efecto de negocio comitean juntos.
 *
 * <p>El efecto de estos tests es un INSERT en una tabla auxiliar: es lo que permite distinguir
 * "no se ejecutó" de "se ejecutó y se revirtió", que es justo la diferencia que el mecanismo
 * promete. Un contador en memoria solo probaría lo primero.
 */
@SpringBootTest(properties = "spring.sql.init.mode=always")
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class IdempotentHandlerIT extends AbstractIntegrationTest {

    private static final String CONSUMER = "test.consumer";

    /** El contexto de la librería no trae actuator; sin este bean el handler mediría al vacío. */
    @TestConfiguration
    static class Metricas {
        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }
    }

    private final IdempotentHandler handler;
    private final ProcessedMessageStore store;
    private final JdbcTemplate jdbc;
    private final MeterRegistry meters;

    IdempotentHandlerIT(
            IdempotentHandler handler, ProcessedMessageStore store, JdbcTemplate jdbc, MeterRegistry meters) {
        this.handler = handler;
        this.store = store;
        this.jdbc = jdbc;
        this.meters = meters;
    }

    @BeforeEach
    void estadoLimpio() {
        jdbc.execute(
                "CREATE TABLE IF NOT EXISTS efecto_de_prueba (id bigserial PRIMARY KEY, message_id text NOT NULL)");
        jdbc.update("DELETE FROM efecto_de_prueba");
        jdbc.update("DELETE FROM processed_message WHERE consumer_name LIKE 'test.%'");
    }

    private void registrarEfecto(String messageId) {
        jdbc.update("INSERT INTO efecto_de_prueba (message_id) VALUES (?)", messageId);
    }

    private int efectos(String messageId) {
        Integer n = jdbc.queryForObject(
                "SELECT count(*) FROM efecto_de_prueba WHERE message_id = ?", Integer.class, messageId);
        return n != null ? n : 0;
    }

    private double contador(String result) {
        return meters.find(IdempotentHandler.METRIC_PROCESSED)
                .tag("consumer", CONSUMER)
                .tag("result", result)
                .counter()
                .count();
    }

    @Test
    void handle_mensajeNuevo_ejecutaElEfectoYDejaLaMarca() {
        String messageId = Ulid.generate();

        boolean ejecutado = handler.handle(CONSUMER, messageId, () -> registrarEfecto(messageId));

        assertThat(ejecutado).isTrue();
        assertThat(efectos(messageId)).isEqualTo(1);
        assertThat(store.isProcessed(CONSUMER, messageId)).isTrue();
    }

    @Test
    void handle_mismoMessageIdDosVeces_ejecutaElEfectoUnaSolaVezYCuentaElDuplicado() {
        String messageId = Ulid.generate();
        handler.handle(CONSUMER, Ulid.generate(), () -> {});
        double okAntes = contador(IdempotentHandler.RESULT_OK);
        double duplicadosAntes = contador(IdempotentHandler.RESULT_DUPLICATE);

        handler.handle(CONSUMER, messageId, () -> registrarEfecto(messageId));
        boolean segundaEjecucion = handler.handle(CONSUMER, messageId, () -> registrarEfecto(messageId));

        assertThat(segundaEjecucion).isFalse();
        assertThat(efectos(messageId)).isEqualTo(1);
        assertThat(contador(IdempotentHandler.RESULT_OK)).isEqualTo(okAntes + 1);
        assertThat(contador(IdempotentHandler.RESULT_DUPLICATE)).isEqualTo(duplicadosAntes + 1);
    }

    @Test
    void handle_efectoQueFalla_revierteLaMarcaYElSiguienteIntentoVuelveAProcesar() {
        String messageId = Ulid.generate();

        assertThatThrownBy(() -> handler.handle(CONSUMER, messageId, () -> {
                    registrarEfecto(messageId);
                    throw new IllegalStateException("la base de destino no responde");
                }))
                .isInstanceOf(IllegalStateException.class);

        // marca y efecto se van juntos: si la marca sobreviviera, la reentrega haría ack sobre
        // un mensaje cuyo efecto nunca ocurrió y el evento se habría perdido en silencio
        assertThat(store.isProcessed(CONSUMER, messageId)).isFalse();
        assertThat(efectos(messageId)).isZero();

        boolean ejecutado = handler.handle(CONSUMER, messageId, () -> registrarEfecto(messageId));

        assertThat(ejecutado).isTrue();
        assertThat(efectos(messageId)).isEqualTo(1);
    }

    @Test
    void handle_mismoMessageIdEnDosConsumidores_ejecutaElEfectoEnCadaUno() {
        String messageId = Ulid.generate();

        handler.handle("test.consumer.a", messageId, () -> registrarEfecto(messageId));
        handler.handle("test.consumer.b", messageId, () -> registrarEfecto(messageId));

        // la PK es (consumer_name, message_id): un fan-out no se deduplica entre consumidores
        assertThat(efectos(messageId)).isEqualTo(2);
    }

    @Test
    void handle_entregasConcurrentesDelMismoMensaje_ejecutaElEfectoUnaSolaVez() throws Exception {
        String messageId = Ulid.generate();
        int hilos = 8;
        AtomicInteger ejecuciones = new AtomicInteger();
        CountDownLatch salida = new CountDownLatch(1);
        List<Callable<Boolean>> entregas = new ArrayList<>();
        for (int i = 0; i < hilos; i++) {
            entregas.add(() -> {
                salida.await();
                return handler.handle(CONSUMER, messageId, () -> {
                    ejecuciones.incrementAndGet();
                    registrarEfecto(messageId);
                });
            });
        }

        long ganadores = 0;
        try (ExecutorService pool = Executors.newFixedThreadPool(hilos)) {
            List<Future<Boolean>> resultados = new ArrayList<>();
            for (Callable<Boolean> entrega : entregas) {
                resultados.add(pool.submit(entrega));
            }
            // todos los hilos ya están en cola: se sueltan a la vez para que compitan de verdad
            salida.countDown();
            for (Future<Boolean> resultado : resultados) {
                if (Boolean.TRUE.equals(resultado.get())) {
                    ganadores++;
                }
            }
        }

        // el ON CONFLICT lo resuelve Postgres: exactamente uno inserta la marca
        assertThat(ganadores).isEqualTo(1);
        assertThat(ejecuciones.get()).isEqualTo(1);
        assertThat(efectos(messageId)).isEqualTo(1);
    }

    @Test
    void handle_sinMessageId_lanzaEnLugarDeProcesarSinDeduplicar() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> handler.handle(CONSUMER, null, () -> registrarEfecto("sin-id")))
                .withMessageContaining("message_id");
    }

    @Test
    void purgeOlderThan_borraLasMarcasVencidasYConservaLasVigentes() {
        String vieja = Ulid.generate();
        String reciente = Ulid.generate();
        handler.handle(CONSUMER, vieja, () -> {});
        handler.handle(CONSUMER, reciente, () -> {});
        jdbc.update(
                "UPDATE processed_message SET processed_at = now() - interval '31 days' WHERE message_id = ?", vieja);

        int borradas = store.purgeOlderThan(Duration.ofDays(30));

        assertThat(borradas).isEqualTo(1);
        assertThat(store.isProcessed(CONSUMER, vieja)).isFalse();
        assertThat(store.isProcessed(CONSUMER, reciente)).isTrue();
    }
}
