plugins {
    id("orderflow.java-conventions")
    alias(libs.plugins.spring.boot)
}

// Consumidor. Su superficie HTTP es actuator, para que Prometheus lo raspe (tarea 4.3, ADR-021), y la
// lectura de stock del front de prueba (tarea 5.1, ADR-027).
dependencies {
    val bom = platform(libs.spring.boot.bom)
    implementation(bom)
    testImplementation(bom)

    implementation(project(":libs:common-events"))
    // trae spring-boot-starter-amqp, el outbox y el IdempotentHandler
    implementation(project(":libs:common-messaging"))

    implementation("org.springframework.boot:spring-boot-starter")
    implementation("org.springframework.boot:spring-boot-starter-data-jpa")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    // Métricas (tarea 4.3, ADR-021). El servidor web sirve /actuator/prometheus y, desde la
    // 5.1, GET /api/v1/stock (ADR-027).
    implementation("org.springframework.boot:spring-boot-starter-web")
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")
    // Trazado distribuido (tarea 4.1, ADR-019): Micrometer Tracing sobre OpenTelemetry, exportado
    // por OTLP a Jaeger. Solo en ejecución: ninguna clase del servicio usa la API de trazas; los
    // spans los abre Spring AMQP.
    runtimeOnly("io.micrometer:micrometer-tracing-bridge-otel")
    // El exportador manda por HTTP con el cliente del JDK, no con OkHttp: OkHttp está escrito en
    // Kotlin y traería kotlin-stdlib, que activa las rutas de Kotlin de Spring (KotlinDetector).
    runtimeOnly("io.opentelemetry:opentelemetry-exporter-otlp") {
        exclude(group = "io.opentelemetry", module = "opentelemetry-exporter-sender-okhttp")
    }
    runtimeOnly("io.opentelemetry:opentelemetry-exporter-sender-jdk")
    implementation("org.flywaydb:flyway-core")
    runtimeOnly("org.flywaydb:flyway-database-postgresql")
    runtimeOnly("org.postgresql:postgresql")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation(project(":libs:common-testing"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
