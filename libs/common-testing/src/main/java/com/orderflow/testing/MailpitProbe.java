package com.orderflow.testing;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import com.fasterxml.jackson.databind.JsonNode;
import com.orderflow.events.EventJson;

/**
 * Lecturas y averías sobre la API HTTP de Mailpit (ADR-022).
 *
 * <p>El buzón es compartido por toda la suite, así que nada se lee "entero": los emails se buscan por
 * el {@code orderId} que lleva el asunto, y cada test usa una orden nueva.
 */
public final class MailpitProbe {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private final String baseUrl;
    private final HttpClient http;

    public MailpitProbe(String baseUrl) {
        this.baseUrl = baseUrl;
        this.http = HttpClient.newBuilder().connectTimeout(TIMEOUT).build();
    }

    /** Los emails cuyo asunto nombra la orden, del más nuevo al más viejo (los resúmenes de la API). */
    public List<JsonNode> messagesAbout(UUID orderId) {
        String consulta = URLEncoder.encode("subject:\"" + orderId + "\"", StandardCharsets.UTF_8);
        List<JsonNode> mensajes = new ArrayList<>();
        get("/api/v1/search?query=" + consulta).path("messages").forEach(mensajes::add);
        return mensajes;
    }

    /** El cuerpo en texto plano de un email, por su {@code ID} de Mailpit. */
    public String textOf(String id) {
        return get("/api/v1/message/" + id).path("Text").asText();
    }

    /** Cuántas veces ha rechazado el SMTP algo desde que arrancó el contenedor. */
    public long smtpRejected() {
        return get("/api/v1/info").path("RuntimeStats").path("SMTPRejected").asLong();
    }

    /** A partir de ahora el SMTP rechaza todo {@code RCPT TO} con {@code code} (modo chaos). */
    public void rejectRecipients(int code) {
        putChaos("{\"Recipient\":{\"ErrorCode\":%d,\"Probability\":100}}".formatted(code));
    }

    /** Apaga todas las averías: el SMTP vuelve a aceptarlo todo. */
    public void acceptAll() {
        putChaos("{\"Sender\":{\"ErrorCode\":451,\"Probability\":0},"
                + "\"Recipient\":{\"ErrorCode\":451,\"Probability\":0},"
                + "\"Authentication\":{\"ErrorCode\":535,\"Probability\":0}}");
    }

    private JsonNode get(String ruta) {
        return enviar(HttpRequest.newBuilder(URI.create(baseUrl + ruta)).GET());
    }

    private void putChaos(String json) {
        enviar(HttpRequest.newBuilder(URI.create(baseUrl + "/api/v1/chaos"))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(json)));
    }

    private JsonNode enviar(HttpRequest.Builder peticion) {
        try {
            HttpResponse<String> respuesta =
                    http.send(peticion.timeout(TIMEOUT).build(), HttpResponse.BodyHandlers.ofString());
            if (respuesta.statusCode() / 100 != 2) {
                throw new IllegalStateException("Mailpit respondió %d a %s: %s"
                        .formatted(respuesta.statusCode(), respuesta.request().uri(), respuesta.body()));
            }
            return EventJson.mapper().readTree(respuesta.body());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
