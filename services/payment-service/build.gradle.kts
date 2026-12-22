plugins {
    id("orderflow.java-conventions")
    alias(libs.plugins.spring.boot)
}

// Consumidor: su única superficie HTTP es actuator, para que Prometheus lo raspe (tarea 4.3, ADR-021).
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
    // Métricas (tarea 4.3, ADR-021). El servidor web es solo para servir /actuator/prometheus: el
    // servicio no tiene ningún controlador. Por aquí sale también el estado del circuit breaker.
    implementation("org.springframework.boot:spring-boot-starter-web")
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")
    // Circuit breaker del gateway (ADR-014). Sin spring-boot-starter-aop a propósito: se usa como
    // decorador, no con @CircuitBreaker. Trae resilience4j-micrometer, que publica su estado.
    // resilience4j-core declara kotlin-stdlib pero ninguna de sus clases lo usa; con él en el
    // classpath Spring activaría sus rutas de Kotlin (KotlinDetector) en un servicio sin Kotlin.
    implementation(libs.resilience4j.spring.boot3) { exclude(group = "org.jetbrains.kotlin") }
    // Trazado distribuido (tarea 4.1, ADR-019): Micrometer Tracing sobre OpenTelemetry, exportado
    // por OTLP a Jaeger. Solo en ejecución: ninguna clase del servicio usa la API de trazas; los
    // spans los abre Spring AMQP.
    runtimeOnly("io.micrometer:micrometer-tracing-bridge-otel")
    // El exportador manda por HTTP con el cliente del JDK, no con OkHttp: OkHttp está escrito en
    // Kotlin y traería de vuelta el kotlin-stdlib que se excluye arriba.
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
