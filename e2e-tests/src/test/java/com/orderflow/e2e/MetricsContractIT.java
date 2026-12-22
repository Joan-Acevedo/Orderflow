package com.orderflow.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderflow.testing.SharedContainers;

/**
 * RNF-08, ADR-021: cada métrica que usan el dashboard de Grafana y la alerta de DLQ la expone de
 * verdad algún servicio o el broker, con el nombre exacto que le da Prometheus.
 *
 * <p>Es el contrato entre el código y {@code infra/}. Si alguien renombra una métrica, le quita el
 * histograma a un timer o cambia el endpoint del broker, ni el build ni Grafana dicen nada: el panel
 * se queda vacío y la alerta no dispara nunca. Aquí falla.
 *
 * <p>Antes se confirma una orden, para mirar los servicios con la saga ya recorrida. No hace falta
 * provocar cada desenlace: las series con etiquetas existen a cero desde el arranque (ADR-021), y
 * que existan es justo lo que se comprueba aquí.
 */
class MetricsContractIT {

    /** Nombre de una métrica en una expresión PromQL: lo nuestro, lo del plugin de RabbitMQ y Resilience4j. */
    private static final Pattern METRICA = Pattern.compile("\\b((?:orderflow|rabbitmq|resilience4j)_[a-z0-9_]+)\\b");

    private static final List<String> SERVICIOS =
            List.of("order-service", "inventory-service", "payment-service", "notification-service");

    /** notification-service no publica eventos: no tiene outbox que medir (ADR-022). */
    private static final List<String> SERVICIOS_CON_OUTBOX =
            List.of("order-service", "inventory-service", "payment-service");

    private static OrderflowStack pila;

    @BeforeAll
    static void unaOrdenConfirmada() {
        pila = OrderflowStack.levantada();
        SagaDriver saga = new SagaDriver(pila);
        String sku = saga.sembrarStock(10);

        UUID confirmada = saga.crearOrden(sku, 1, new BigDecimal("10.00"));

        saga.esperarEstado(confirmada, "CONFIRMED");
    }

    @Test
    void cadaMetricaDelDashboardYDeLaAlerta_laExponeAlgunServicioOElBroker() {
        Set<String> usadas = new TreeSet<>();
        usadas.addAll(metricasDe(expresionesDelDashboard()));
        usadas.addAll(metricasDe(expresionesDeLasAlertas()));
        // Si las expresiones dejaran de leerse, el test pasaría sin comprobar nada
        assertThat(usadas)
                .contains(
                        "orderflow_saga_duration_seconds_bucket",
                        "rabbitmq_queue_messages_unacked",
                        "resilience4j_circuitbreaker_state");

        Set<String> expuestas = new TreeSet<>();
        pila.scrapesDePrometheus().values().forEach(scrape -> expuestas.addAll(nombresDe(scrape)));
        expuestas.addAll(nombresDe(scrapeDelBroker()));

        assertThat(expuestas)
                .as("métricas que usa infra/ y nadie expone. Expuestas: %s", expuestas)
                .containsAll(usadas);
    }

    @Test
    void cadaMetricaPropia_llevaElServicioQueLaEmite() {
        Map<String, String> scrapes = pila.scrapesDePrometheus();
        assertThat(scrapes).containsOnlyKeys(SERVICIOS);

        scrapes.forEach((servicio, scrape) -> {
            List<String> propias = scrape.lines()
                    .filter(linea -> linea.startsWith("orderflow_"))
                    .toList();
            assertThat(propias)
                    .as("%s no expone métricas de OrderFlow", servicio)
                    .isNotEmpty();
            // Sin la etiqueta, los paneles por servicio mezclarían los cuatro
            assertThat(propias)
                    .as("métricas de %s sin service=\"%s\"", servicio, servicio)
                    .allSatisfy(linea -> assertThat(linea).contains("service=\"" + servicio + "\""));
        });
    }

    @Test
    void lasMetricasDelOutbox_lasPublicanLosTresServiciosConUnValor() {
        // El panel del outbox va por servicio: el que no las publicara desaparecería sin avisar.
        // Con valor, no solo el nombre: los gauges existen desde el constructor, y valen NaN hasta
        // que el hilo de muestreo arranca con el contexto y toma su primera muestra.
        Awaitility.await("los tres servicios publican pendientes y lag del outbox con valor")
                .atMost(Duration.ofSeconds(30))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() -> {
                    Map<String, String> scrapes = pila.scrapesDePrometheus();
                    for (String servicio : SERVICIOS_CON_OUTBOX) {
                        for (String metrica : List.of("orderflow_outbox_pending", "orderflow_outbox_lag_seconds")) {
                            assertThat(valorDe(scrapes.get(servicio), metrica))
                                    .as("%s de %s", metrica, servicio)
                                    .isFinite();
                        }
                    }
                });
    }

    @Test
    void unServicioSinOutbox_noPublicaSusMetricas() {
        // Si notification-service las publicara, valdrían NaN para siempre: consultaría una tabla
        // outbox_event que no tiene, y el panel del outbox enseñaría un servicio roto que no lo está
        assertThat(nombresDe(pila.scrapesDePrometheus().get("notification-service")))
                .doesNotContain("orderflow_outbox_pending", "orderflow_outbox_lag_seconds");
    }

    // ---------- lo que usa infra/ ----------

    private static List<String> expresionesDelDashboard() {
        Path dashboard = Infra.dir().resolve("grafana/provisioning/dashboards/orderflow.json");
        JsonNode raiz;
        try {
            raiz = new ObjectMapper().readTree(dashboard.toFile());
        } catch (IOException e) {
            throw new UncheckedIOException("No se pudo leer " + dashboard, e);
        }
        List<String> expresiones = new ArrayList<>();
        raiz.path("panels").forEach(panel -> panel.path("targets")
                .forEach(target -> expresiones.add(target.path("expr").asText())));
        assertThat(expresiones).as("el dashboard no tiene consultas").isNotEmpty();
        return expresiones;
    }

    @SuppressWarnings("unchecked")
    private static List<String> expresionesDeLasAlertas() {
        Path reglas = Infra.dir().resolve("prometheus/rules/orderflow-alerts.yml");
        Map<String, Object> raiz;
        try (InputStream entrada = Files.newInputStream(reglas)) {
            raiz = new Yaml().load(entrada);
        } catch (IOException e) {
            throw new UncheckedIOException("No se pudo leer " + reglas, e);
        }
        List<String> expresiones = new ArrayList<>();
        for (Map<String, Object> grupo : (List<Map<String, Object>>) raiz.get("groups")) {
            for (Map<String, Object> regla : (List<Map<String, Object>>) grupo.get("rules")) {
                expresiones.add((String) regla.get("expr"));
            }
        }
        assertThat(expresiones).as("no hay reglas de alerta").isNotEmpty();
        return expresiones;
    }

    private static Set<String> metricasDe(List<String> expresiones) {
        Set<String> metricas = new TreeSet<>();
        for (String expresion : expresiones) {
            Matcher nombre = METRICA.matcher(expresion);
            while (nombre.find()) {
                metricas.add(nombre.group(1));
            }
        }
        return metricas;
    }

    // ---------- lo que se expone ----------

    /** Lo que raspa el Prometheus del compose: el endpoint por objeto, el único con la etiqueta queue. */
    private static String scrapeDelBroker() {
        URI uri = URI.create("http://%s:%d/metrics/per-object"
                .formatted(
                        SharedContainers.RABBITMQ.getHost(),
                        SharedContainers.RABBITMQ.getMappedPort(SharedContainers.RABBITMQ_PROMETHEUS_PORT)));
        try (HttpClient http =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
            HttpResponse<String> respuesta = http.send(
                    HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10)).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(respuesta.statusCode()).as("GET %s", uri).isEqualTo(200);
            return respuesta.body();
        } catch (IOException e) {
            throw new UncheckedIOException("No se pudo leer " + uri, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrumpido leyendo " + uri, e);
        }
    }

    /** El valor de la única serie de esa métrica en el scrape; {@code NaN} si no está. */
    private static double valorDe(String scrape, String metrica) {
        List<String> series = scrape.lines()
                .filter(linea -> linea.startsWith(metrica + "{") || linea.startsWith(metrica + " "))
                .toList();
        assertThat(series).as("series de %s", metrica).hasSizeLessThanOrEqualTo(1);
        if (series.isEmpty()) {
            return Double.NaN;
        }
        String linea = series.get(0);
        return Double.parseDouble(linea.substring(linea.lastIndexOf(' ') + 1));
    }

    /** Los nombres de las series de un scrape en formato texto de Prometheus, sin comentarios. */
    private static Set<String> nombresDe(String scrape) {
        Set<String> nombres = new TreeSet<>();
        scrape.lines()
                .filter(linea -> !linea.isBlank() && !linea.startsWith("#"))
                .forEach(linea -> nombres.add(linea.split("[{ ]", 2)[0]));
        return nombres;
    }
}
