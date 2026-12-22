package com.orderflow.payment.infrastructure.persistence;

import java.util.UUID;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import com.orderflow.payment.application.OrderLock;

/**
 * El cerrojo de la orden con {@code pg_advisory_xact_lock} (ADR-017). Postgres lo suelta solo al
 * comitear o revertir, así que no hay unlock que olvidar.
 *
 * <p>Va por el {@link JdbcTemplate} y comparte conexión con JPA: el gestor de transacciones de JPA
 * expone la suya al {@code DataSource}, y el cerrojo queda dentro de la misma transacción que el
 * cobro o la devolución.
 */
@Component
public class PostgresAdvisoryOrderLock implements OrderLock {

    private static final ResultSetExtractor<Void> SIN_RESULTADO = rs -> null;

    private final JdbcTemplate jdbc;

    public PostgresAdvisoryOrderLock(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public void lock(UUID orderId) {
        // En autocommit, la sentencia sería su propia transacción: el cerrojo se soltaría al
        // acabarla y el cobro y el vencimiento volverían a no verse, sin un solo error
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("El cerrojo de la orden " + orderId
                    + " se toma dentro de una transacción, y no hay ninguna activa");
        }
        jdbc.query("SELECT pg_advisory_xact_lock(?)", SIN_RESULTADO, keyOf(orderId));
    }

    /**
     * La clave del cerrojo: las dos mitades del UUID combinadas con XOR. Dos órdenes pueden
     * compartirla; entonces se esperan entre sí sin necesidad, pero no se rompe nada. Es pública
     * para que los tests tomen el mismo cerrojo que el código.
     */
    public static long keyOf(UUID orderId) {
        return orderId.getMostSignificantBits() ^ orderId.getLeastSignificantBits();
    }
}
