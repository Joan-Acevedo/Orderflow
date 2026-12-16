package com.orderflow.messaging.retry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;

class RetryPropertiesTest {

    @Test
    void sinConfigurar_usaLosCuatroEscalonesDelPlan() {
        // ningún servicio declara los escalones en su YAML: lo que corre en producción es esto
        assertThat(new RetryProperties(null).tiers())
                .containsExactly(
                        Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(2), Duration.ofMinutes(10));
    }

    @Test
    void sinNingunEscalon_seRechazaAlArrancar() {
        // una lista vacía mandaría todo transitorio a la DLQ al primer fallo, sin avisar
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new RetryProperties(List.of()))
                .withMessageContaining("orderflow.retry.tiers");
    }

    @Test
    void conUnEscalonDeMenosDeUnMilisegundo_seRechazaAlArrancar() {
        // x-message-ttl va en milisegundos: 500 µs se redondearía a 0 y el mensaje volvería al
        // instante, que es el bucle a máxima velocidad que los escalones evitan
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new RetryProperties(List.of(Duration.ofSeconds(5), Duration.ofNanos(500_000))))
                .withMessageContaining("orderflow.retry.tiers");
    }
}
