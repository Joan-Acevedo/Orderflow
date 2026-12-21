package com.orderflow.inventory.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;

/** RF-09: el estado de la reserva es la segunda capa de idempotencia de la compensación (ADR-015). */
class StockReservationTest {

    private static StockReservation unaReserva() {
        return StockReservation.create(UUID.randomUUID(), List.of(new ReservationLine("SKU-1", 3)));
    }

    @Test
    void release_deUnaReservaActiva_devuelveOtraLiberadaSinTocarLaOriginal() {
        StockReservation activa = unaReserva();

        StockReservation liberada = activa.release();

        assertThat(liberada.isReleased()).isTrue();
        assertThat(liberada.releasedAt()).isNotNull().isAfterOrEqualTo(activa.createdAt());
        // la reserva sigue siendo la misma: mismo id, orden y líneas
        assertThat(liberada.id()).isEqualTo(activa.id());
        assertThat(liberada.orderId()).isEqualTo(activa.orderId());
        assertThat(liberada.lines()).isEqualTo(activa.lines());
        // inmutable, como el resto del dominio de inventario
        assertThat(activa.isReleased()).isFalse();
        assertThat(activa.releasedAt()).isNull();
    }

    @Test
    void release_deUnaReservaYaLiberada_lanza() {
        StockReservation liberada = unaReserva().release();

        assertThatIllegalStateException().isThrownBy(liberada::release);
    }
}
