plugins {
    id("orderflow.java-conventions")
}

// Contratos de evento: records + sobre CloudEvents. Solo serialización, nada de web ni JPA.
// Invariante 5: aquí NUNCA entra una entidad de persistencia.
dependencies {
    val bom = platform(libs.spring.boot.bom)
    implementation(bom)
    testImplementation(bom)

    api("com.fasterxml.jackson.core:jackson-databind")
    api("com.fasterxml.jackson.datatype:jackson-datatype-jsr310")

    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("org.assertj:assertj-core")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
