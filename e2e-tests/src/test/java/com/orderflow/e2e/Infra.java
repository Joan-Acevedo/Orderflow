package com.orderflow.e2e;

import java.nio.file.Files;
import java.nio.file.Path;

/**
 * El directorio {@code infra/} del repo: el compose, Prometheus y Grafana (ADR-021). Lo pasa el
 * build (ver {@code e2e-tests/build.gradle.kts}); el respaldo relativo es para lanzar el test desde
 * el IDE, igual que con los recursos de cada servicio en {@link OrderflowStack}.
 */
final class Infra {

    private Infra() {}

    static Path dir() {
        String propiedad = System.getProperty("orderflow.e2e.infra");
        Path dir = propiedad != null ? Path.of(propiedad) : Path.of("..", "infra");
        if (!Files.isDirectory(dir)) {
            throw new IllegalStateException(
                    "No encuentro infra/ en %s. Ejecuta la suite con `./gradlew :e2e-tests:test`".formatted(dir));
        }
        return dir;
    }
}
