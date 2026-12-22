package com.orderflow.payment.infrastructure.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;

import javax.sql.DataSource;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestConstructor;
import org.springframework.transaction.support.TransactionTemplate;

import com.orderflow.payment.application.OrderLock;
import com.orderflow.testing.AbstractIntegrationTest;

/**
 * El cerrojo de la orden de ADR-017, mirado desde fuera: que lo retiene la transacción del consumidor
 * hasta que comitea o revierte.
 *
 * <p>Las carreras de {@code RefundOnTimeoutIT} no lo prueban. En ellas el cerrojo lo tiene siempre
 * el test y el consumidor solo espera, así que pasarían aunque el adaptador lo tomara en otra
 * conexión en autocommit. En producción ese cerrojo se soltaría al acabar la sentencia, y el cobro y
 * el vencimiento volverían a no verse. Aquí lo toma el adaptador, y otra conexión intenta quitárselo.
 *
 * <p>Comparte contexto con los demás IT del servicio: mismas properties.
 */
@SpringBootTest(
        properties = {
            "orderflow.outbox.publisher.enabled=false",
            // sin latencia: el test no gana nada esperando 80 ms por intento
            "payment.simulator.latency=0ms"
        })
@TestConstructor(autowireMode = TestConstructor.AutowireMode.ALL)
class PostgresAdvisoryOrderLockIT extends AbstractIntegrationTest {

    private final OrderLock orderLock;
    private final TransactionTemplate tx;
    private final DataSource dataSource;

    PostgresAdvisoryOrderLockIT(OrderLock orderLock, TransactionTemplate tx, DataSource dataSource) {
        this.orderLock = orderLock;
        this.tx = tx;
        this.dataSource = dataSource;
    }

    @Test
    void lock_dentroDeUnaTransaccion_loRetieneHastaElCommit() {
        UUID orderId = UUID.randomUUID();

        tx.executeWithoutResult(status -> {
            orderLock.lock(orderId);
            assertThat(otraConexionLoConsigue(orderId))
                    .as("mientras dura la transacción, ninguna otra conexión lo toma")
                    .isFalse();
        });

        assertThat(otraConexionLoConsigue(orderId))
                .as("al comitear, Postgres lo suelta")
                .isTrue();
    }

    @Test
    void lock_cuandoLaTransaccionSeRevierte_loSueltaIgual() {
        UUID orderId = UUID.randomUUID();

        // un cobro que falla y se reintenta no puede dejar la orden bloqueada
        tx.executeWithoutResult(status -> {
            orderLock.lock(orderId);
            status.setRollbackOnly();
        });

        assertThat(otraConexionLoConsigue(orderId)).isTrue();
    }

    @Test
    void lock_sinTransaccionActiva_seNiegaEnVezDeNoProtegerNada() {
        assertThatThrownBy(() -> orderLock.lock(UUID.randomUUID()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("transacción");
    }

    /**
     * Intenta el mismo cerrojo desde una conexión propia del pool, en autocommit: si lo consigue, lo
     * suelta al acabar la sentencia, así que mirar no deja nada bloqueado.
     */
    private boolean otraConexionLoConsigue(UUID orderId) {
        try (Connection otra = dataSource.getConnection();
                PreparedStatement intento = otra.prepareStatement("SELECT pg_try_advisory_xact_lock(?)")) {
            intento.setLong(1, PostgresAdvisoryOrderLock.keyOf(orderId));
            try (ResultSet resultado = intento.executeQuery()) {
                resultado.next();
                return resultado.getBoolean(1);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("No se pudo consultar el cerrojo de la orden " + orderId, e);
        }
    }
}
