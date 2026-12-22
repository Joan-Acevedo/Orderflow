plugins {
    id("orderflow.java-conventions")
}

// Outbox, IdempotentHandler, topología AMQP, clasificación de errores, retry/DLQ.
// Es el corazón del proyecto: lo que aquí se rompe, se rompe en los cuatro servicios.
dependencies {
    val bom = platform(libs.spring.boot.bom)
    implementation(bom)
    testImplementation(bom)

    api(project(":libs:common-events"))
    api("org.springframework.boot:spring-boot-starter-amqp")
    // El outbox es SQL plano vía JdbcTemplate: esta librería no usa JPA a propósito
    // (menos magia entre el mecanismo y la base).
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("io.micrometer:micrometer-core")
    // Solo la API: el outbox guarda el contexto del span activo y abre el span de publicación
    // (ADR-020). El puente con OpenTelemetry lo trae cada servicio en ejecución (ADR-019).
    // `api` y no `implementation`: Tracer y Propagator salen en firmas públicas (OutboxTracing).
    api("io.micrometer:micrometer-tracing")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation(project(":libs:common-testing"))
    // OutboxTracePropagationIT monta un tracer de OpenTelemetry de verdad, que exporta a memoria
    testImplementation("io.micrometer:micrometer-tracing-bridge-otel")
    testImplementation("io.opentelemetry:opentelemetry-sdk-trace")
    testRuntimeOnly("org.postgresql:postgresql")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
