package com.orderflow.inventory.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import org.junit.jupiter.api.Test;

class StockItemTest {

    @Test
    void reserve_conDisponibleSuficiente_mueveDeDisponibleAReservado() {
        StockItem item = StockItem.rehydrate("SKU-1", 10, 2);

        item.reserve(3);

        // el total (disponible + reservado) no cambia: reservar no consume, aparta
        assertThat(item.available()).isEqualTo(7);
        assertThat(item.reserved()).isEqualTo(5);
    }

    @Test
    void reserve_porEncimaDelDisponible_lanzaSinDejarExistenciasNegativas() {
        StockItem item = StockItem.rehydrate("SKU-1", 2, 0);

        assertThatExceptionOfType(InsufficientStockException.class)
                .isThrownBy(() -> item.reserve(3))
                .satisfies(e -> {
                    assertThat(e.requested()).isEqualTo(3);
                    assertThat(e.available()).isEqualTo(2);
                });
        assertThat(item.available()).isEqualTo(2);
    }

    @Test
    void reserve_conCantidadNoPositiva_lanza() {
        StockItem item = StockItem.rehydrate("SKU-1", 10, 0);

        assertThatIllegalArgumentException().isThrownBy(() -> item.reserve(0));
    }

    @Test
    void release_conReservadoSuficiente_devuelveDeReservadoADisponible() {
        StockItem item = StockItem.rehydrate("SKU-1", 7, 5);

        item.release(3);

        // la operación inversa de reserve: el total (disponible + reservado) tampoco cambia
        assertThat(item.available()).isEqualTo(10);
        assertThat(item.reserved()).isEqualTo(2);
    }

    @Test
    void release_porEncimaDeLoReservado_lanzaSinTocarLasExistencias() {
        StockItem item = StockItem.rehydrate("SKU-1", 7, 2);

        // liberar 3 de 2 dejaría reservado en negativo: el almacén está descuadrado, no es un
        // desenlace de negocio
        assertThatExceptionOfType(StockMismatchException.class).isThrownBy(() -> item.release(3));
        assertThat(item.available()).isEqualTo(7);
        assertThat(item.reserved()).isEqualTo(2);
    }

    @Test
    void release_conCantidadNoPositiva_lanza() {
        StockItem item = StockItem.rehydrate("SKU-1", 7, 2);

        assertThatIllegalArgumentException().isThrownBy(() -> item.release(0));
    }

    @Test
    void rehydrate_conExistenciasNegativas_lanza() {
        assertThatIllegalArgumentException().isThrownBy(() -> StockItem.rehydrate("SKU-1", -1, 0));
    }
}
