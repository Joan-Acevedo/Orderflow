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
    void rehydrate_conExistenciasNegativas_lanza() {
        assertThatIllegalArgumentException().isThrownBy(() -> StockItem.rehydrate("SKU-1", -1, 0));
    }
}
