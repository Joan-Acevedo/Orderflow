package com.orderflow.messaging;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.autoconfigure.transaction.TransactionAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.orderflow.messaging.idempotency.IdempotentHandler;
import com.orderflow.messaging.idempotency.ProcessedMessageStore;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * Cablea la idempotencia del consumidor (tarea 2.1) en el servicio anfitrión. Aparece con solo
 * tener DataSource y un gestor de transacciones: cada uno de los cuatro consumidores necesita
 * exactamente lo mismo y ninguno debería volver a escribirlo.
 *
 * <p>La tabla {@code processed_message} la crea la migración Flyway de cada servicio: esta
 * librería no envía migraciones al classpath de nadie —dos servicios con numeraciones distintas
 * chocarían—, igual que ya hace con {@code outbox_event}.
 */
@AutoConfiguration(after = {JdbcTemplateAutoConfiguration.class, TransactionAutoConfiguration.class})
public class IdempotencyAutoConfiguration {

    @Bean
    @ConditionalOnBean(JdbcTemplate.class)
    public ProcessedMessageStore processedMessageStore(JdbcTemplate jdbcTemplate) {
        return new ProcessedMessageStore(jdbcTemplate);
    }

    @Bean
    @ConditionalOnBean({JdbcTemplate.class, PlatformTransactionManager.class})
    public IdempotentHandler idempotentHandler(
            ProcessedMessageStore store,
            PlatformTransactionManager transactionManager,
            ObjectProvider<MeterRegistry> meterRegistry) {
        // Fallback sin exportación: los cuatro servicios llevan actuator, pero el handler no
        // puede dejar de existir por eso. Un registro vacío mantiene el contador vivo en
        // memoria en lugar de sembrar el código de comprobaciones de null.
        return new IdempotentHandler(
                store,
                new TransactionTemplate(transactionManager),
                meterRegistry.getIfAvailable(SimpleMeterRegistry::new));
    }
}
