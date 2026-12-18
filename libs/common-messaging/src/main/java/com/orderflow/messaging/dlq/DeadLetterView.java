package com.orderflow.messaging.dlq;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Un mensaje de la DLQ tal como lo devuelve el peek (RF-10, ADR-013).
 *
 * @param deathReason el {@code x-death-reason} de ADR-012, o null si el mensaje llegó por el DLX
 *     nativo de su cola: ese respaldo no lleva diagnóstico, y el peek tiene que mostrarlo igual
 * @param headers todos, también el diagnóstico y el {@code x-death} del broker si lo hay
 * @param payloadEncoding {@code string} si el cuerpo es UTF-8 válido; si no, {@code base64}
 */
public record DeadLetterView(
        String messageId,
        String type,
        String deathReason,
        Map<String, Object> headers,
        String payload,
        String payloadEncoding) {

    public DeadLetterView {
        // no Map.copyOf, que rechaza nulls: un header AMQP puede valer void y en JSON llega como null
        headers = headers != null ? Collections.unmodifiableMap(new LinkedHashMap<>(headers)) : Map.of();
    }
}
