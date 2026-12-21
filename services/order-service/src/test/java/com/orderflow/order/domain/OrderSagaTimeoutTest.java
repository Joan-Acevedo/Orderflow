package com.orderflow.order.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

/** Qué esperas vigila el timeout de saga y a dónde lleva vencer cada una (RF-11, ADR-016). */
class OrderSagaTimeoutTest {

    private static final Instant CORTE = Instant.parse("2026-01-01T12:00:00Z");

    private static Order ordenEn(OrderStatus estado, Instant desde) {
        return Order.rehydrate(
                UUID.randomUUID(),
                UUID.randomUUID(),
                List.of(new OrderLine("SKU-1", 1, new BigDecimal("10.00"))),
                new BigDecimal("10.00"),
                "EUR",
                estado,
                "01CORRELACION",
                0,
                desde,
                desde);
    }

    @ParameterizedTest
    @CsvSource({"PENDING, CANCELLED", "INVENTORY_RESERVED, COMPENSATING"})
    void timeOut_enUnaEsperaVigiladaYVencida_pasaAlDestinoDelTimeout(OrderStatus desde, OrderStatus destino) {
        Order orden = ordenEn(desde, CORTE.minus(Duration.ofMinutes(5)));

        orden.timeOut(CORTE);

        assertThat(orden.status()).isEqualTo(destino);
        // la transición reinicia el reloj: COMPENSATING empieza a contar desde ahora
        assertThat(orden.statusChangedAt()).isAfter(CORTE);
    }

    @ParameterizedTest
    @EnumSource(
            value = OrderStatus.class,
            names = {"COMPENSATING", "CONFIRMED", "CANCELLED"})
    void isStalledSince_enUnEstadoQueNoVigilaElTimeout_esFalsoAunqueSeaViejo(OrderStatus estado) {
        Order orden = ordenEn(estado, CORTE.minus(Duration.ofDays(1)));

        assertThat(orden.isStalledSince(CORTE)).isFalse();
        assertThatIllegalStateException().isThrownBy(() -> orden.timeOut(CORTE));
        assertThat(orden.status()).isEqualTo(estado);
    }

    @Test
    void isStalledSince_conLaUltimaTransicionPosteriorAlCorte_esFalso() {
        // es lo que ve el barrido cuando un evento de la saga movió la orden entre la consulta y el
        // cerrojo: ya no está parada, aunque lo estuviera al buscarla
        Order orden = ordenEn(OrderStatus.INVENTORY_RESERVED, CORTE.plusMillis(1));

        assertThat(orden.isStalledSince(CORTE)).isFalse();
        assertThatIllegalStateException().isThrownBy(() -> orden.timeOut(CORTE));
        assertThat(orden.status()).isEqualTo(OrderStatus.INVENTORY_RESERVED);
    }

    @Test
    void isStalledSince_justoEnElCorte_esFalso() {
        // el corte es exclusivo, como el "<" de la consulta del barrido
        assertThat(ordenEn(OrderStatus.PENDING, CORTE).isStalledSince(CORTE)).isFalse();
    }

    @Test
    void watchedBySagaTimeout_sonLasDosEsperasDeLaSaga() {
        assertThat(OrderStatus.watchedBySagaTimeout())
                .containsExactlyInAnyOrder(OrderStatus.PENDING, OrderStatus.INVENTORY_RESERVED);
    }

    @ParameterizedTest
    @EnumSource(OrderStatus.class)
    void onSagaTimeout_siempreEsUnaTransicionPermitidaPorLaMaquina(OrderStatus estado) {
        // el timeout no abre caminos nuevos: usa los de §4.4, y transitionTo lo vuelve a validar
        if (estado.isWatchedBySagaTimeout()) {
            assertThat(estado.canTransitionTo(estado.onSagaTimeout())).isTrue();
        } else {
            assertThatIllegalStateException().isThrownBy(estado::onSagaTimeout);
        }
    }
}
