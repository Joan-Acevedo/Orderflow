plugins {
    id("orderflow.java-conventions")
    alias(libs.plugins.spring.boot)
}

dependencies {
    val bom = platform(libs.spring.boot.bom)
    implementation(bom)
    testImplementation(bom)

    implementation("org.springframework.boot:spring-boot-starter")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    // Trazado distribuido (tarea 4.1, ADR-019), igual que en los otros tres servicios. Hoy no abre
    // ningún span: el consumidor y su bloque de RabbitMQ llegan con la tarea 4.4.
    runtimeOnly("io.micrometer:micrometer-tracing-bridge-otel")
    // El exportador manda por HTTP con el cliente del JDK, no con OkHttp: OkHttp está escrito en
    // Kotlin y traería kotlin-stdlib, que activa las rutas de Kotlin de Spring (KotlinDetector).
    runtimeOnly("io.opentelemetry:opentelemetry-exporter-otlp") {
        exclude(group = "io.opentelemetry", module = "opentelemetry-exporter-sender-okhttp")
    }
    runtimeOnly("io.opentelemetry:opentelemetry-exporter-sender-jdk")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation(project(":libs:common-testing"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
