package com.orderflow.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.List;

import org.junit.jupiter.api.Test;

/**
 * Lo que promete {@link PuertosLibres}: los puertos que {@link SharedContainers} fija en sus
 * contenedores salen de debajo del rango efímero (32768 en adelante en Linux), del que Docker reparte
 * sus puertos dinámicos. Con {@code new ServerSocket(0)} salían de ese rango, y en CI Docker le dio
 * uno a otro contenedor entre la elección y el arranque: "Bind for 0.0.0.0:32813 failed: port is
 * already allocated".
 */
class PuertosLibresTest {

    @Test
    void elegir_doscientosPuertos_todosPorDebajoDelRangoEfimeroYDistintos() {
        List<Integer> puertos = PuertosLibres.elegir(200);

        assertThat(puertos).hasSize(200).doesNotHaveDuplicates().allSatisfy(puerto -> assertThat(puerto)
                .isBetween(20_000, 32_767));
    }

    @Test
    void elegir_conUnPuertoDelTramoOcupado_daElOtro() throws IOException {
        int libre = puertoConElAnteriorLibre();
        try (ServerSocket ocupado = new ServerSocket(libre - 1)) {
            assertThat(PuertosLibres.elegir(1, ocupado.getLocalPort(), libre)).containsExactly(libre);
        }
    }

    @Test
    void elegir_sinPuertosLibresEnElTramo_fallaDiciendoCuantosFaltan() throws IOException {
        try (ServerSocket ocupado = new ServerSocket(0)) {
            int puerto = ocupado.getLocalPort();

            assertThatThrownBy(() -> PuertosLibres.elegir(1, puerto, puerto))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("entre %d y %d".formatted(puerto, puerto));
        }
    }

    /** Un puerto libre cuyo anterior también lo está, para ocupar el anterior en el test. */
    private static int puertoConElAnteriorLibre() throws IOException {
        while (true) {
            int candidato;
            try (ServerSocket socket = new ServerSocket(0)) {
                candidato = socket.getLocalPort();
            }
            if (libre(candidato - 1)) {
                return candidato;
            }
        }
    }

    private static boolean libre(int puerto) {
        try (ServerSocket prueba = new ServerSocket(puerto)) {
            return prueba.isBound();
        } catch (IOException ocupado) {
            return false;
        }
    }
}
