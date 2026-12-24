package com.orderflow.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.UncheckedIOException;
import java.util.UUID;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Las reglas de compatibilidad de ADR-008 dependen de cómo lee {@link EventJson}: qué ignora y qué
 * rechaza. Si alguien cambia el mapper, estos tests dicen qué regla deja de valer.
 *
 * <p>Se lee como lo haría un consumidor que aún no se ha actualizado, con el record que conoce.
 */
class EventCompatibilityTest {

    private static final UUID ORDER_ID = UUID.fromString("4f2a0000-0000-0000-0000-000000000001");

    @Test
    void readEnvelope_conUnCampoNuevoEnData_loIgnora() {
        // añadir un campo es compatible: no sube a .v2 porque el lector viejo lo ignora
        String json = pagoFallidoCon(data -> data.put("gatewayCode", "05"), sobre -> {});

        EventEnvelope<PaymentFailedV1> leido = EventJson.readEnvelope(json, PaymentFailedV1.class);

        assertThat(leido.data().reason()).isEqualTo(PaymentFailedV1.Reason.CARD_DECLINED);
    }

    @Test
    void readEnvelope_conLaExtensionTraceparentDeCloudEvents_laIgnora() {
        // el sobre ya no tiene el campo: quitarlo fue compatible porque un mensaje que lo traiga
        // se sigue leyendo
        String json = pagoFallidoCon(
                data -> {},
                sobre -> sobre.put("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"));

        EventEnvelope<PaymentFailedV1> leido = EventJson.readEnvelope(json, PaymentFailedV1.class);

        assertThat(leido.type()).isEqualTo(PaymentFailedV1.TYPE);
    }

    @Test
    void readEnvelope_conUnValorDeEnumQueNoConoce_lanzaExcepcion() {
        // por esto un valor nuevo de enum exige .v2: el lector viejo no lo puede leer, y el
        // ErrorClassifier manda el mensaje a la DLQ al primer intento
        String json = pagoFallidoCon(data -> data.put("reason", "FRAUD_SUSPECTED"), sobre -> {});

        assertThatThrownBy(() -> EventJson.readEnvelope(json, PaymentFailedV1.class))
                .isInstanceOf(UncheckedIOException.class)
                .hasCauseInstanceOf(InvalidFormatException.class);
    }

    @Test
    void readEnvelope_sinUnCampoObligatorio_lanzaExcepcion() {
        // quitar un campo exige .v2: el lector lo rechaza, y una excepción de Jackson en la cadena
        // es lo que el ErrorClassifier trata como permanente
        String json = pagoFallidoCon(data -> data.remove("reason"), sobre -> {});

        assertThatThrownBy(() -> EventJson.readEnvelope(json, PaymentFailedV1.class))
                .isInstanceOf(UncheckedIOException.class)
                .hasCauseInstanceOf(JacksonException.class);
    }

    @Test
    void readEnvelope_sinUnCampoBooleano_loLeeComoFalseSinAvisar() {
        // quitar un campo primitivo tampoco es compatible, aunque no falle: el lector lee otra cosa.
        // Aquí un GATEWAY_TIMEOUT, que es reintentable, se leería como no reintentable
        String json = pagoFallidoCon(
                data -> {
                    data.put("reason", "GATEWAY_TIMEOUT");
                    data.remove("retriable");
                },
                sobre -> {});

        EventEnvelope<PaymentFailedV1> leido = EventJson.readEnvelope(json, PaymentFailedV1.class);

        assertThat(leido.data().retriable()).isFalse();
    }

    /** Un {@code payment.failed.v1} tal como sale del productor, con el cambio aplicado encima. */
    private static String pagoFallidoCon(Consumer<ObjectNode> cambioEnData, Consumer<ObjectNode> cambioEnSobre) {
        EventEnvelope<PaymentFailedV1> sobre = EventEnvelope.of(
                "/orderflow/payment-service",
                "order/" + ORDER_ID,
                new PaymentFailedV1(ORDER_ID, PaymentFailedV1.Reason.CARD_DECLINED, false),
                null,
                null);
        ObjectNode arbol = EventJson.mapper().valueToTree(sobre);
        cambioEnData.accept((ObjectNode) arbol.get("data"));
        cambioEnSobre.accept(arbol);
        return arbol.toString();
    }
}
