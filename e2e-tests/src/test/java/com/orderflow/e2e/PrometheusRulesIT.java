package com.orderflow.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/**
 * RNF-08, ADR-021: la alerta de DLQ dispara cuando debe y solo entonces, y la configuración de
 * Prometheus del compose es válida. Lo comprueba {@code promtool}, con los casos de {@code
 * infra/prometheus/tests/} y la misma imagen que levanta el compose.
 *
 * <p>No usa la pila: vive en este módulo porque es el de solo test que ya tiene Docker y acceso al
 * repo entero. Sin él, un error en la regla solo se vería al levantar el compose, y una regla que no
 * dispara no se ve nunca.
 */
class PrometheusRulesIT {

    private static final Path PROMETHEUS = Infra.dir().resolve("prometheus");

    private static final Pattern IMAGEN =
            Pattern.compile("^\\s*image:\\s*(prom/prometheus:\\S+)\\s*$", Pattern.MULTILINE);

    @Test
    void alertas_conSusCasos_pasanPromtool() {
        String salida = promtool("test", "rules", "/etc/prometheus/tests/orderflow-alerts.test.yml");

        assertThat(salida).contains("SUCCESS").doesNotContain("FAILED");
    }

    @Test
    void configuracion_esValidaYCargaLasReglas() {
        String salida = promtool("check", "config", "/etc/prometheus/prometheus.yml");

        // si el glob de rule_files dejara de casar, la config seguiría siendo válida y sin alertas
        assertThat(salida).contains("is valid prometheus config file").contains("1 rules found");
    }

    /**
     * Corre promtool y devuelve lo que escribió. El contenedor termina solo: si sale con un código
     * distinto de 0, {@code start()} lanza, y aquí se convierte en un fallo con la salida de promtool.
     */
    private static String promtool(String... argumentos) {
        GenericContainer<?> contenedor = new GenericContainer<>(imagenDelCompose())
                .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint("promtool"))
                .withCommand(argumentos)
                .withCopyFileToContainer(MountableFile.forHostPath(PROMETHEUS), "/etc/prometheus")
                .withStartupCheckStrategy(new OneShotStartupCheckStrategy().withTimeout(Duration.ofMinutes(2)));
        try {
            contenedor.start();
            return contenedor.getLogs();
        } catch (RuntimeException e) {
            throw new AssertionError(
                    "promtool %s falló:%n%s".formatted(String.join(" ", argumentos), salidaDe(contenedor)), e);
        } finally {
            contenedor.stop();
        }
    }

    private static String salidaDe(GenericContainer<?> contenedor) {
        try {
            return contenedor.getLogs();
        } catch (RuntimeException sinLogs) {
            return "(sin salida: el contenedor no llegó a correr)";
        }
    }

    /** La de {@code infra/docker-compose.yml}: subirla allí sube también la que corre este test. */
    static DockerImageName imagenDelCompose() {
        String compose;
        try {
            compose = Files.readString(Infra.dir().resolve("docker-compose.yml"));
        } catch (IOException e) {
            throw new UncheckedIOException("No se pudo leer infra/docker-compose.yml", e);
        }
        Matcher imagen = IMAGEN.matcher(compose);
        if (!imagen.find()) {
            throw new IllegalStateException("infra/docker-compose.yml no tiene un servicio con imagen prom/prometheus");
        }
        return DockerImageName.parse(imagen.group(1));
    }
}
