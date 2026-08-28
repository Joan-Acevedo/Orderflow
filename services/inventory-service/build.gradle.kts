plugins {
    id("orderflow.java-conventions")
    alias(libs.plugins.spring.boot)
}

// Consumidor puro: no expone HTTP. La superficie de actuator sobre web llega con la
// observabilidad del Sprint 4 (tarea 4.3), cuando Prometheus tenga a quién raspar.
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
    implementation("org.flywaydb:flyway-core")
    runtimeOnly("org.flywaydb:flyway-database-postgresql")
    runtimeOnly("org.postgresql:postgresql")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation(project(":libs:common-testing"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
