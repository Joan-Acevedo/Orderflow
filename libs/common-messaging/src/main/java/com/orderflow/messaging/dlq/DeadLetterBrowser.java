package com.orderflow.messaging.dlq;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orderflow.messaging.topology.OrderflowTopology;

/**
 * Lee los mensajes de una DLQ sin consumirlos (RF-10, ADR-013), con la API HTTP de management de
 * RabbitMQ: {@code POST /api/queues/{vhost}/{cola}/get} con {@code ackmode=ack_requeue_true}.
 *
 * <p>No es una lectura pura: el broker entrega cada mensaje y lo devuelve a su sitio, que queda
 * marcado como {@code redelivered}. Mientras dura la llamada están sin ack, y un replay simultáneo
 * puede no verlos.
 *
 * <p>Se usa {@code java.net.http} y no un cliente de Spring: así la librería no arrastra {@code
 * spring-web} a los servicios que solo consumen.
 */
public class DeadLetterBrowser {

    /** Tope de {@code limit}. Cada mensaje puede traer 8 KB solo de diagnóstico (ADR-012). */
    public static final int MAX_LIMIT = 100;

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final TypeReference<LinkedHashMap<String, Object>> HEADERS = new TypeReference<>() {};

    private final HttpClient http;
    private final String baseUrl;
    private final String virtualHost;
    private final String authorization;
    private final ObjectMapper json = new ObjectMapper();

    /**
     * @param username un usuario con el tag {@code management} y lectura sobre las DLQ
     */
    public DeadLetterBrowser(URI managementUrl, String virtualHost, String username, String password) {
        this.http = HttpClient.newBuilder()
                // Sin fijarla, el cliente del JDK pide pasar a HTTP/2 (Upgrade: h2c) y el servidor de
                // management cierra la conexión con un POST con cuerpo: "EOF reached while reading"
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(TIMEOUT)
                .build();
        String url = managementUrl.toString();
        this.baseUrl = url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
        this.virtualHost = virtualHost == null || virtualHost.isBlank() ? "/" : virtualHost;
        this.authorization = "Basic "
                + Base64.getEncoder().encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Los primeros {@code limit} mensajes de la DLQ, en el orden de la cola.
     *
     * @throws IllegalArgumentException si {@code queue} no es una DLQ o {@code limit} se sale de
     *     1..{@value #MAX_LIMIT}: leer así una cola de trabajo devolvería mensajes a sus consumidores
     *     marcados como reentregados
     * @throws DeadLetterQueueNotFoundException si la cola no existe
     * @throws ManagementApiException si la API no responde o no devuelve la lista de mensajes
     */
    public List<DeadLetterView> peek(String queue, int limit) {
        OrderflowTopology.workQueueOf(queue);
        if (limit < 1 || limit > MAX_LIMIT) {
            throw new IllegalArgumentException("limit=%d fuera de 1..%d".formatted(limit, MAX_LIMIT));
        }
        HttpResponse<String> respuesta = enviar(queue, limit);
        if (respuesta.statusCode() == 404) {
            throw new DeadLetterQueueNotFoundException(queue);
        }
        if (respuesta.statusCode() != 200) {
            throw new ManagementApiException("La API de management respondió %d al leer '%s': %s"
                    .formatted(respuesta.statusCode(), queue, recortar(respuesta.body())));
        }
        return leer(queue, respuesta.body());
    }

    private HttpResponse<String> enviar(String queue, int limit) {
        URI uri = URI.create("%s/api/queues/%s/%s/get".formatted(baseUrl, segmento(virtualHost), segmento(queue)));
        try {
            String cuerpo = json.writeValueAsString(Map.of(
                    "count", limit,
                    // devuelve cada mensaje a su sitio: ack_requeue_false sería un borrado
                    "ackmode", "ack_requeue_true",
                    // texto si es UTF-8 válido, base64 si no: el JSON del peek nunca se rompe
                    "encoding", "auto"));
            HttpRequest peticion = HttpRequest.newBuilder(uri)
                    .timeout(TIMEOUT)
                    .header("Authorization", authorization)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(cuerpo))
                    .build();
            return http.send(peticion, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        } catch (IOException e) {
            // la causa va en el mensaje: es lo único que verá quien reciba el 502
            throw new ManagementApiException("No se pudo llamar a la API de management en %s: %s".formatted(uri, e), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ManagementApiException("Se interrumpió la llamada a la API de management", e);
        }
    }

    private List<DeadLetterView> leer(String queue, String cuerpo) {
        try {
            JsonNode mensajes = json.readTree(cuerpo);
            if (!mensajes.isArray()) {
                throw new ManagementApiException("La API de management no devolvió una lista al leer '%s': %s"
                        .formatted(queue, recortar(cuerpo)));
            }
            List<DeadLetterView> vistas = new ArrayList<>();
            for (JsonNode mensaje : mensajes) {
                JsonNode props = mensaje.path("properties");
                Map<String, Object> headers =
                        props.has("headers") ? json.convertValue(props.get("headers"), HEADERS) : Map.of();
                Object motivo = headers.get(DeadLetterPublisher.HEADER_REASON);
                vistas.add(new DeadLetterView(
                        texto(props, "message_id"),
                        texto(props, "type"),
                        motivo != null ? motivo.toString() : null,
                        headers,
                        texto(mensaje, "payload"),
                        texto(mensaje, "payload_encoding")));
            }
            return vistas;
        } catch (JsonProcessingException | IllegalArgumentException e) {
            throw new ManagementApiException("La API de management devolvió un JSON ilegible al leer " + queue, e);
        }
    }

    private static String texto(JsonNode nodo, String campo) {
        JsonNode valor = nodo.get(campo);
        return valor == null || valor.isNull() ? null : valor.asText();
    }

    /** Un segmento de ruta: el vhost por defecto es {@code /}, que tiene que viajar como {@code %2F}. */
    private static String segmento(String valor) {
        return URLEncoder.encode(valor, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String recortar(String texto) {
        return texto.length() <= 500 ? texto : texto.substring(0, 500) + "...";
    }
}
