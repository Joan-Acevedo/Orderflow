plugins {
    id("orderflow.java-conventions")
}

// AbstractIntegrationTest con Testcontainers, fixtures y helpers de Awaitility.
// Invariante 6: cero H2. Las versiones de Testcontainers las gestiona el BOM de Spring Boot.
//
// NO depende de common-messaging a propósito: esa librería usa common-testing en sus tests,
// y la dependencia inversa cerraría un ciclo entre proyectos. Los helpers de aquí hablan
// SQL y nombres de cola, no tipos de la librería de mensajería.
dependencies {
    val bom = platform(libs.spring.boot.bom)
    implementation(bom)
    testImplementation(bom)

    api(project(":libs:common-events"))
    api("org.springframework.boot:spring-boot-starter-test")
    api("org.springframework.boot:spring-boot-starter-jdbc")
    api("org.springframework.boot:spring-boot-starter-amqp")
    api("org.springframework.boot:spring-boot-testcontainers")
    api("org.testcontainers:junit-jupiter")
    api("org.testcontainers:postgresql")
    api("org.testcontainers:rabbitmq")
    // ContainerLifecycle usa el cliente de Docker directamente; llega transitivo por
    // testcontainers, pero un cambio de scope aguas arriba rompería la compilación.
    api("com.github.docker-java:docker-java-api")
    api("org.awaitility:awaitility")
    // ReglasDeArquitectura (ADR-026). Cada servicio las ejecuta en su ArquitecturaTest, así que el
    // motor de JUnit 5 de ArchUnit tiene que llegarles por aquí.
    api(libs.archunit.junit5)
    runtimeOnly("org.postgresql:postgresql")

    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
