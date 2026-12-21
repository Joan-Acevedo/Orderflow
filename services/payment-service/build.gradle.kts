plugins {
    id("orderflow.java-conventions")
    alias(libs.plugins.spring.boot)
}

// Consumidor puro: no expone HTTP. El endpoint de administración del simulador y la superficie
// de actuator sobre web llegan con la observabilidad del Sprint 4.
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
    // Circuit breaker del gateway (ADR-014). Sin spring-boot-starter-aop a propósito: se usa como
    // decorador, no con @CircuitBreaker. Trae resilience4j-micrometer, que publica su estado.
    // resilience4j-core declara kotlin-stdlib pero ninguna de sus clases lo usa; con él en el
    // classpath Spring activaría sus rutas de Kotlin (KotlinDetector) en un servicio sin Kotlin.
    implementation(libs.resilience4j.spring.boot3) { exclude(group = "org.jetbrains.kotlin") }
    implementation("org.flywaydb:flyway-core")
    runtimeOnly("org.flywaydb:flyway-database-postgresql")
    runtimeOnly("org.postgresql:postgresql")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation(project(":libs:common-testing"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
