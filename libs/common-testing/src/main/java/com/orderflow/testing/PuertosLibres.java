package com.orderflow.testing;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Elige los puertos del host que {@link SharedContainers} fija en sus contenedores.
 *
 * <p>Salen de [20000, 32767], por debajo del rango efímero. De 32768 en adelante reparten puertos
 * el sistema ({@code new ServerSocket(0)}, las conexiones salientes) y Docker (los puertos
 * dinámicos, como el de Ryuk). Un puerto elegido ahí podía acabar en otro contenedor entre la
 * elección y el arranque. En CI pasó con "Bind for 0.0.0.0:32813 failed: port is already
 * allocated". Por debajo de 32768 solo se usa un puerto que alguien pide por su número, y entonces
 * el socket de prueba no se puede abrir.
 *
 * <p>Si Docker corre sin su proxy de puertos, un puerto publicado no tiene socket en el host y la
 * prueba no lo ve. Por eso el recorrido empieza en un punto al azar: es improbable caer en los
 * puertos de la JVM anterior mientras Ryuk retira sus contenedores.
 */
final class PuertosLibres {

    static final int DESDE = 20_000;
    static final int HASTA = 32_767;

    private PuertosLibres() {}

    /** {@code cuantos} puertos distintos y libres de [{@value #DESDE}, {@value #HASTA}]. */
    static List<Integer> elegir(int cuantos) {
        return elegir(cuantos, DESDE, HASTA);
    }

    /** {@code cuantos} puertos distintos y libres de [{@code desde}, {@code hasta}]. */
    static List<Integer> elegir(int cuantos, int desde, int hasta) {
        int tramo = hasta - desde + 1;
        int inicio = ThreadLocalRandom.current().nextInt(tramo);
        List<Integer> elegidos = new ArrayList<>(cuantos);
        for (int i = 0; i < tramo && elegidos.size() < cuantos; i++) {
            int puerto = desde + (inicio + i) % tramo;
            if (estaLibre(puerto)) {
                elegidos.add(puerto);
            }
        }
        if (elegidos.size() < cuantos) {
            throw new IllegalStateException("Hacen falta %d puertos libres entre %d y %d y solo hay %d"
                    .formatted(cuantos, desde, hasta, elegidos.size()));
        }
        return List.copyOf(elegidos);
    }

    private static boolean estaLibre(int puerto) {
        try (ServerSocket prueba = new ServerSocket(puerto)) {
            return prueba.isBound();
        } catch (IOException ocupado) {
            return false;
        }
    }
}
