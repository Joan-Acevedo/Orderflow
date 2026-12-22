plugins {
    id("orderflow.java-conventions")
    alias(libs.plugins.spring.boot)
}

dependencies {
    val bom = platform(libs.spring.boot.bom)
    implementation(bom)
    testImplementation(bom)

    implementation(project(":libs:common-events"))
    implementation(project(":libs:common-messaging"))

    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.boot:spring-boot-starter-validation")
    implementation("org.springframework.boot:spring-boot-starter-data-jpa")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    // Métricas (tarea 4.3, ADR-021): /actuator/prometheus, que raspa el Prometheus del compose
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")
    // Trazado distribuido (tarea 4.1, ADR-019): Micrometer Tracing sobre OpenTelemetry, exportado
    // por OTLP a Jaeger. Solo en ejecución: ninguna clase del servicio usa la API de trazas; los
    // spans los abren Spring MVC y Spring AMQP.
    runtimeOnly("io.micrometer:micrometer-tracing-bridge-otel")
    // El exportador manda por HTTP con el cliente del JDK, no con OkHttp: OkHttp está escrito en
    // Kotlin y traería kotlin-stdlib, que activa las rutas de Kotlin de Spring (KotlinDetector).
    runtimeOnly("io.opentelemetry:opentelemetry-exporter-otlp") {
        exclude(group = "io.opentelemetry", module = "opentelemetry-exporter-sender-okhttp")
    }
    runtimeOnly("io.opentelemetry:opentelemetry-exporter-sender-jdk")
    // Un solo barrido del timeout de saga a la vez aunque haya réplicas (ADR-016)
    implementation(libs.shedlock.spring)
    implementation(libs.shedlock.provider.jdbc.template)
    implementation("org.flywaydb:flyway-core")
    runtimeOnly("org.flywaydb:flyway-database-postgresql")
    runtimeOnly("org.postgresql:postgresql")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation(project(":libs:common-testing"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
