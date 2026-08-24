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

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation(project(":libs:common-testing"))
    testRuntimeOnly("org.postgresql:postgresql")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
