package com.orderflow.events;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;

class EventEnvelopeTest {

    private static final String SOURCE = "/orderflow/order-service";

    private static OrderCreatedV1 unaOrdenCreada() {
        return new OrderCreatedV1(
                UUID.fromString("4f2a0000-0000-0000-0000-000000000001"),
                UUID.fromString("4f2a0000-0000-0000-0000-000000000002"),
                List.of(new OrderCreatedV1.Line("SKU-1", 2, new BigDecimal("29.99"))),
                new BigDecimal("59.98"),
                "EUR");
    }

    @Test
    void of_conPayload_derivaTypeIdYDataschemaDelEvento() {
        OrderCreatedV1 data = unaOrdenCreada();

        EventEnvelope<OrderCreatedV1> envelope = EventEnvelope.of(SOURCE, "order/4f2a", data, null, null, null);

        assertThat(envelope.type()).isEqualTo("order.created.v1");
        assertThat(envelope.id()).hasSize(26);
        assertThat(envelope.dataSchema()).isEqualTo("orderflow://contracts/order.created.v1.json");
        assertThat(envelope.specVersion()).isEqualTo("1.0");
        assertThat(envelope.dataContentType()).isEqualTo("application/json");
    }

    @Test
    void of_sinCorrelationId_iniciaLaSagaConSuPropioId() {
        EventEnvelope<OrderCreatedV1> envelope =
                EventEnvelope.of(SOURCE, "order/4f2a", unaOrdenCreada(), null, null, null);

        assertThat(envelope.correlationId()).isEqualTo(envelope.id());
        assertThat(envelope.causationId()).isNull();
    }

    @Test
    void of_conCorrelationIdHeredado_loPropagaSinTocarlo() {
        String correlacion = Ulid.generate();
        String causa = Ulid.generate();

        EventEnvelope<OrderCreatedV1> envelope =
                EventEnvelope.of(SOURCE, "order/4f2a", unaOrdenCreada(), correlacion, causa, null);

        assertThat(envelope.correlationId()).isEqualTo(correlacion);
        assertThat(envelope.causationId()).isEqualTo(causa);
    }

    @Test
    void canonico_conTypeQueNoCoincideConElPayload_lanzaExcepcion() {
        EventEnvelope<OrderCreatedV1> valido =
                EventEnvelope.of(SOURCE, "order/4f2a", unaOrdenCreada(), null, null, null);

        org.assertj.core.api.Assertions.assertThatIllegalArgumentException()
                .isThrownBy(() -> new EventEnvelope<>(
                        valido.specVersion(),
                        valido.id(),
                        valido.source(),
                        "payment.failed.v1", // routing key que contradice el payload
                        valido.subject(),
                        valido.time(),
                        valido.dataContentType(),
                        valido.dataSchema(),
                        valido.correlationId(),
                        valido.causationId(),
                        valido.traceparent(),
                        valido.data()))
                .withMessageContaining("no coincide");
    }

    @Test
    void toJson_deUnSobre_usaLosAtributosCloudEventsEnMinusculasYFechasIso() throws Exception {
        EventEnvelope<OrderCreatedV1> envelope =
                EventEnvelope.of(SOURCE, "order/4f2a", unaOrdenCreada(), null, null, "00-abc-def-01");

        JsonNode json = EventJson.mapper().readTree(EventJson.toJson(envelope));

        assertThat(json.get("specversion").asText()).isEqualTo("1.0");
        assertThat(json.has("correlationid")).isTrue();
        assertThat(json.has("dataschema")).isTrue();
        assertThat(json.has("datacontenttype")).isTrue();
        assertThat(json.get("traceparent").asText()).isEqualTo("00-abc-def-01");
        // ISO-8601 UTC, nunca epoch numérico
        assertThat(json.get("time").isTextual()).isTrue();
        assertThat(json.get("time").asText()).contains("T").endsWith("Z");
        // los null (causationid aquí) se omiten, no viajan como null
        assertThat(json.has("causationid")).isFalse();
        // el payload va anidado en data con sus campos de negocio
        assertThat(json.get("data").get("totalAmount").decimalValue()).isEqualByComparingTo("59.98");
    }

    @Test
    void readEnvelope_delJsonEmitido_reconstruyeElSobreCompleto() {
        EventEnvelope<OrderCreatedV1> original =
                EventEnvelope.of(SOURCE, "order/4f2a", unaOrdenCreada(), null, null, null);

        EventEnvelope<OrderCreatedV1> leido = EventJson.readEnvelope(EventJson.toJson(original), OrderCreatedV1.class);

        assertThat(leido).isEqualTo(original);
    }

    @Test
    void readEnvelope_conCamposDesconocidos_losIgnoraPorCompatibilidadHaciaDelante() {
        String json = EventJson.toJson(EventEnvelope.of(SOURCE, "order/4f2a", unaOrdenCreada(), null, null, null));
        String conExtras = json.replaceFirst("\\{", "{\"campoFuturo\":\"x\",");

        EventEnvelope<OrderCreatedV1> leido = EventJson.readEnvelope(conExtras, OrderCreatedV1.class);

        assertThat(leido.type()).isEqualTo("order.created.v1");
    }
}
