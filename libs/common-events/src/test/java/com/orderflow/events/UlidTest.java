package com.orderflow.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.util.Random;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

class UlidTest {

    private static final String CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";

    @Test
    void generate_siempre_produce26CaracteresDelAlfabetoCrockford() {
        IntStream.range(0, 1_000).forEach(i -> {
            String ulid = Ulid.generate();
            assertThat(ulid).hasSize(26);
            assertThat(ulid.chars()).allMatch(c -> CROCKFORD.indexOf(c) >= 0);
        });
    }

    @Test
    void generate_conTimestampsCrecientes_ordenaLexicograficamente() {
        Random random = new Random(42);
        String antes = Ulid.generate(1_000_000L, random);
        String despues = Ulid.generate(1_000_001L, random);
        assertThat(antes).isLessThan(despues);
    }

    @Test
    void timestampOf_deUnUlidGenerado_recuperaElTimestampExacto() {
        long timestamp = 1_766_620_800_123L;
        String ulid = Ulid.generate(timestamp, new Random(7));
        assertThat(Ulid.timestampOf(ulid)).isEqualTo(timestamp);
    }

    @Test
    void generate_conTimestampFueraDe48Bits_lanzaExcepcion() {
        assertThatIllegalArgumentException().isThrownBy(() -> Ulid.generate(1L << 48, new Random()));
        assertThatIllegalArgumentException().isThrownBy(() -> Ulid.generate(-1L, new Random()));
    }

    @Test
    void timestampOf_conPrimerCaracterFueraDelRangoDe48Bits_lanzaExcepcion() {
        // '8' como primer carácter implica un timestamp de más de 48 bits (spec ULID)
        assertThatIllegalArgumentException().isThrownBy(() -> Ulid.timestampOf("8" + "0".repeat(25)));
    }

    @Test
    void timestampOf_conCaracterFueraDelAlfabeto_lanzaExcepcion() {
        assertThatIllegalArgumentException().isThrownBy(() -> Ulid.timestampOf("ILOU" + "0".repeat(22)));
        assertThatIllegalArgumentException().isThrownBy(() -> Ulid.timestampOf("corto"));
    }
}
