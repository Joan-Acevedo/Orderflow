plugins {
    id("orderflow.java-conventions")
    alias(libs.plugins.spring.boot)
}

// Consumidor de order.* que avisa por email (tarea 4.4, ADR-022). No publica eventos: no tiene outbox.
// Su única superficie HTTP es actuator, para que Prometheus lo raspe (ADR-021).
dependencies {
    val bom = platform(libs.spring.boot.bom)
    implementation(bom)
    testImplementation(bom)

    implementation(project(":libs:common-events"))
    // trae spring-boot-starter-amqp, el IdempotentHandler y el ack manual con retry y DLQ
    implementation(project(":libs:common-messaging"))

    implementation("org.springframework.boot:spring-boot-starter")
    // Sin JPA: una tabla propia que se escribe con un INSERT … ON CONFLICT (ADR-022)
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-mail")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    // Métricas (ADR-021). El servidor web es solo para servir /actuator/prometheus: el servicio no
    // tiene ningún controlador.
    implementation("org.springframework.boot:spring-boot-starter-web")
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")
    // Trazado distribuido (tarea 4.1, ADR-019), igual que en los otros tres servicios: los spans los
    // abre Spring AMQP al consumir.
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
