plugins {
    id("orderflow.java-conventions")
}

// AbstractIntegrationTest con Testcontainers, fixtures y helpers de Awaitility.
// Invariante 6: cero H2. Las versiones de Testcontainers las gestiona el BOM de Spring Boot.
dependencies {
    val bom = platform(libs.spring.boot.bom)
    implementation(bom)
    testImplementation(bom)

    api(project(":libs:common-events"))
    api("org.springframework.boot:spring-boot-starter-test")
    api("org.springframework.boot:spring-boot-testcontainers")
    api("org.testcontainers:junit-jupiter")
    api("org.testcontainers:postgresql")
    api("org.testcontainers:rabbitmq")
    api("org.awaitility:awaitility")
    runtimeOnly("org.postgresql:postgresql")

    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
