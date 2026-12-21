package com.orderflow.order.infrastructure.scheduling;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;

import net.javacrumbs.shedlock.core.LockProvider;
import net.javacrumbs.shedlock.provider.jdbctemplate.JdbcTemplateLockProvider;
import net.javacrumbs.shedlock.spring.annotation.EnableSchedulerLock;

/**
 * Jobs programados de {@code order-service} y su cerrojo distribuido (ADR-016).
 *
 * <p>Es el primer {@code @Scheduled} de negocio. El publicador del outbox no lo usa: corre en su
 * propio hilo para no compartir el planificador. Este job sí lo comparte, y el planificador por
 * defecto de Spring tiene un solo hilo. Si se añade otro job, conviene darle un pool propio.
 *
 * <p>{@code defaultLockAtMostFor} es la red para un {@code @SchedulerLock} que no declare el suyo.
 * El del timeout lo declara.
 */
@Configuration(proxyBeanMethods = false)
@EnableScheduling
@EnableSchedulerLock(defaultLockAtMostFor = "PT1M")
@EnableConfigurationProperties(SagaTimeoutProperties.class)
public class SchedulingConfiguration {

    /**
     * Cerrojo en la tabla {@code shedlock} (V6) con la hora de la JVM y no la de la base. Con
     * {@code usingDbTime()} ShedLock escribe un timestamp sin zona, y en una columna
     * {@code timestamptz} se leería en la zona de cada sesión (ADR-016, alternativa E).
     */
    @Bean
    LockProvider lockProvider(JdbcTemplate jdbcTemplate) {
        return new JdbcTemplateLockProvider(JdbcTemplateLockProvider.Configuration.builder()
                .withJdbcTemplate(jdbcTemplate)
                .withTableName("shedlock")
                .build());
    }
}
