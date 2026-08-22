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
    api("org.springframework.boot:spring-boot-starter-data-jpa")
    implementation("io.micrometer:micrometer-core")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
