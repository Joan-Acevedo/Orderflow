package com.orderflow.order.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class OrderTest {

    private static Order unaOrden() {
        return Order.create(
                UUID.randomUUID(),
                "EUR",
                List.of(
                        new OrderLine("SKU-1", 2, new BigDecimal("29.99")),
                        new OrderLine("SKU-2", 1, new BigDecimal("10.00"))));
    }

    @Test
    void create_conLineasValidas_calculaElTotalYArrancaEnPending() {
        Order order = unaOrden();

        assertThat(order.totalAmount()).isEqualByComparingTo("69.98");
        assertThat(order.status()).isEqualTo(OrderStatus.PENDING);
        assertThat(order.id()).isNotNull();
        assertThat(order.correlationId()).isNull();
    }

    @Test
    void create_sinLineas_lanzaExcepcion() {
        assertThatIllegalArgumentException().isThrownBy(() -> Order.create(UUID.randomUUID(), "EUR", List.of()));
    }

    @Test
    void create_conMonedaInvalida_lanzaExcepcion() {
        List<OrderLine> lineas = List.of(new OrderLine("SKU-1", 1, new BigDecimal("1.00")));
        assertThatIllegalArgumentException().isThrownBy(() -> Order.create(UUID.randomUUID(), "eur", lineas));
        assertThatIllegalArgumentException().isThrownBy(() -> Order.create(UUID.randomUUID(), "EURO", lineas));
    }

    @Test
    void assignCorrelation_dosVeces_lanzaExcepcion() {
        Order order = unaOrden();
        order.assignCorrelation("01ABC");

        assertThatIllegalStateException().isThrownBy(() -> order.assignCorrelation("01DEF"));
    }

    @ParameterizedTest
    @CsvSource({
        "PENDING,            INVENTORY_RESERVED",
        "PENDING,            CANCELLED",
        "INVENTORY_RESERVED, CONFIRMED",
        "INVENTORY_RESERVED, COMPENSATING",
        "COMPENSATING,       CANCELLED",
    })
    void canTransitionTo_transicionPermitida_devuelveTrue(OrderStatus desde, OrderStatus hacia) {
        assertThat(desde.canTransitionTo(hacia)).isTrue();
    }

    @ParameterizedTest
    @CsvSource({
        "PENDING,            CONFIRMED",
        "PENDING,            COMPENSATING",
        "INVENTORY_RESERVED, CANCELLED",
        "COMPENSATING,       CONFIRMED",
        "CONFIRMED,          CANCELLED",
        "CANCELLED,          PENDING",
    })
    void canTransitionTo_transicionProhibida_devuelveFalse(OrderStatus desde, OrderStatus hacia) {
        assertThat(desde.canTransitionTo(hacia)).isFalse();
    }

    @ParameterizedTest
    @CsvSource({
        "PENDING,            INVENTORY_RESERVED, true",
        // a través de INVENTORY_RESERVED: los caminos de más de un paso cuentan
        "PENDING,            COMPENSATING,       true",
        "PENDING,            CONFIRMED,          true",
        "INVENTORY_RESERVED, CANCELLED,          true",
        // no es reflexiva: un estado no se precede a sí mismo
        "PENDING,            PENDING,            false",
        "INVENTORY_RESERVED, PENDING,            false",
        // ramas distintas: de la compensación no se vuelve al cobro
        "COMPENSATING,       CONFIRMED,          false",
        "CONFIRMED,          CANCELLED,          false",
        "CANCELLED,          INVENTORY_RESERVED, false",
    })
    void precedes_segunLosCaminosDeLaMaquina_diceSiSePuedeLlegar(
            OrderStatus desde, OrderStatus hacia, boolean esperado) {
        assertThat(desde.precedes(hacia)).isEqualTo(esperado);
    }

    @Test
    void transitionTo_enElAgregado_actualizaEstadoYMarcaDeTiempo() {
        Order order = unaOrden();
        var antes = order.statusChangedAt();

        order.transitionTo(OrderStatus.INVENTORY_RESERVED);

        assertThat(order.status()).isEqualTo(OrderStatus.INVENTORY_RESERVED);
        assertThat(order.statusChangedAt()).isAfterOrEqualTo(antes);
    }

    @Test
    void transitionTo_ilegalEnElAgregado_lanzaIllegalStateTransition() {
        Order order = unaOrden();

        assertThatExceptionOfType(IllegalStateTransitionException.class)
                .isThrownBy(() -> order.transitionTo(OrderStatus.CONFIRMED));
        assertThat(order.status()).isEqualTo(OrderStatus.PENDING);
    }

    @Test
    void estadosTerminales_noAdmitenNingunaTransicion() {
        assertThat(OrderStatus.CONFIRMED.isTerminal()).isTrue();
        assertThat(OrderStatus.CANCELLED.isTerminal()).isTrue();
        assertThat(OrderStatus.PENDING.isTerminal()).isFalse();
    }
}
