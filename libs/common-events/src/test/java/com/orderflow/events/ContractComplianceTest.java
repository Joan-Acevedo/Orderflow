package com.orderflow.events;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import com.fasterxml.jackson.databind.JsonNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SchemaValidatorsConfig;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;

/**
 * RNF-09: todo evento emitido cumple su JSON Schema en /contracts. Un cambio incompatible en un
 * DTO sin nueva versión de contrato (o al revés) rompe el build (ADR-008).
 */
class ContractComplianceTest {

    private static final Path CONTRACTS_DIR = contractsDir();

    private static final JsonSchemaFactory FACTORY = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012);
    private static final SchemaValidatorsConfig CONFIG = SchemaValidatorsConfig.builder()
            // que "format": "uuid" / "date-time" validen de verdad, no sean solo anotación
            .formatAssertionsEnabled(true)
            .build();

    private static final UUID ORDER_ID = UUID.fromString("4f2a0000-0000-0000-0000-000000000001");

    /** Un ejemplar representativo de CADA evento del catálogo. */
    static Stream<EventData> todosLosEventos() {
        return Stream.of(
                new OrderCreatedV1(
                        ORDER_ID,
                        UUID.randomUUID(),
                        List.of(new OrderCreatedV1.Line("SKU-1", 2, new BigDecimal("29.99"))),
                        new BigDecimal("59.98"),
                        "EUR"),
                new OrderConfirmedV1(ORDER_ID, Instant.parse("2026-08-21T14:08:00Z")),
                new OrderCancelledV1(ORDER_ID, "SAGA_TIMEOUT", Instant.parse("2026-08-21T14:10:00Z")),
                new OrderTimedOutV1(ORDER_ID, Instant.parse("2026-08-21T14:10:00Z")),
                new InventoryReservedV1(
                        ORDER_ID,
                        UUID.randomUUID(),
                        List.of(new InventoryReservedV1.Line("SKU-1", 2)),
                        new BigDecimal("59.98"),
                        "EUR"),
                new InventoryReservationFailedV1(
                        ORDER_ID,
                        InventoryReservationFailedV1.Reason.OUT_OF_STOCK,
                        List.of(new InventoryReservationFailedV1.MissingLine("SKU-1", 2, 0))),
                new InventoryReleasedV1(ORDER_ID, UUID.randomUUID(), "PAYMENT_FAILED"),
                new PaymentSucceededV1(ORDER_ID, UUID.randomUUID(), new BigDecimal("59.98"), "AUTH-123"),
                new PaymentFailedV1(ORDER_ID, PaymentFailedV1.Reason.CARD_DECLINED, false),
                new PaymentRefundedV1(
                        ORDER_ID, UUID.randomUUID(), UUID.randomUUID(), new BigDecimal("59.98"), "SAGA_TIMEOUT"));
    }

    @ParameterizedTest
    @MethodSource("todosLosEventos")
    void serializar_cualquierEventoDelCatalogo_cumpleSuJsonSchema(EventData evento) {
        JsonNode data = EventJson.mapper().valueToTree(evento);

        Set<ValidationMessage> errores = schemaDe(evento.eventType()).validate(data);

        assertThat(errores)
                .as("violaciones de %s: %s", evento.eventType(), errores)
                .isEmpty();
    }

    @Test
    void catalogoDeEventos_yFixturesDeEsteTest_cubrenExactamenteLosMismosTipos() {
        Set<String> catalogo = Stream.of(EventData.class.getPermittedSubclasses())
                .map(ContractComplianceTest::typeConstantOf)
                .collect(Collectors.toSet());
        Set<String> fixtures = todosLosEventos().map(EventData::eventType).collect(Collectors.toSet());

        // si aparece un evento nuevo sin fixture aquí, este test rompe el build
        assertThat(fixtures).isEqualTo(catalogo);
    }

    @Test
    void directorioDeContratos_yCatalogoDeEventos_cubrenExactamenteLosMismosTipos() throws IOException {
        Set<String> tiposDelCatalogo =
                todosLosEventos().map(EventData::eventType).collect(Collectors.toSet());
        Set<String> tiposConSchema;
        try (Stream<Path> files = Files.list(CONTRACTS_DIR)) {
            tiposConSchema = files.map(p -> p.getFileName().toString())
                    .filter(n -> n.endsWith(".json"))
                    .map(n -> n.substring(0, n.length() - ".json".length()))
                    .collect(Collectors.toSet());
        }

        // ni evento sin contrato, ni contrato huérfano
        assertThat(tiposConSchema).isEqualTo(tiposDelCatalogo);
    }

    @Test
    void cadaSchema_declaraElIdCanonicoQueAnunciaElSobre() throws IOException {
        try (Stream<Path> files = Files.list(CONTRACTS_DIR)) {
            for (Path schemaFile :
                    files.filter(p -> p.toString().endsWith(".json")).toList()) {
                String type = schemaFile.getFileName().toString().replace(".json", "");
                JsonNode schema = EventJson.mapper().readTree(Files.readString(schemaFile));
                assertThat(schema.path("$id").asText())
                        .as("$id de %s", schemaFile.getFileName())
                        .isEqualTo(EventEnvelope.schemaUriOf(type));
            }
        }
    }

    @Test
    void validar_unPayloadQueViolaElContrato_produceErrores() {
        // prueba de que el validador no es un no-op: sin orderId y con campo desconocido
        JsonNode roto = EventJson.mapper()
                .createObjectNode()
                .put("campoDesconocido", "x")
                .put("confirmedAt", "2026-08-21T14:08:00Z");

        Set<ValidationMessage> errores = schemaDe(OrderConfirmedV1.TYPE).validate(roto);

        assertThat(errores).isNotEmpty();
    }

    private static JsonSchema schemaDe(String eventType) {
        Path schemaFile = CONTRACTS_DIR.resolve(eventType + ".json");
        assertThat(schemaFile).as("contrato de %s", eventType).exists();
        try {
            JsonNode node = EventJson.mapper().readTree(Files.readString(schemaFile));
            return FACTORY.getSchema(node, CONFIG);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String typeConstantOf(Class<?> eventClass) {
        try {
            return (String) eventClass.getField("TYPE").get(null);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Todo evento expone la constante TYPE: " + eventClass, e);
        }
    }

    private static Path contractsDir() {
        String fromGradle = System.getProperty("orderflow.contracts.dir");
        if (fromGradle != null) {
            return Path.of(fromGradle);
        }
        // fallback para runners de IDE que no pasan la property: subir hasta la raíz del repo
        Path dir = Path.of("").toAbsolutePath();
        while (dir != null && !Files.isDirectory(dir.resolve("contracts"))) {
            dir = dir.getParent();
        }
        if (dir == null) {
            throw new IllegalStateException("No se encontró el directorio /contracts subiendo desde "
                    + Path.of("").toAbsolutePath());
        }
        return dir.resolve("contracts");
    }
}
