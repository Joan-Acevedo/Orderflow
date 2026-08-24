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
    testImplementation(libs.json.schema.validator)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

// ContractComplianceTest valida cada evento emitido contra su schema en /contracts (RNF-09).
// La ruta viaja por system property para no depender del working directory del runner.
// Los schemas se declaran como inputs del task: sin esto, editar un contrato dejaría el
// test en UP-TO-DATE y un contrato roto pasaría el build sin re-ejecutarse.
tasks.named<Test>("test") {
    inputs.dir(rootDir.resolve("contracts")).withPathSensitivity(PathSensitivity.RELATIVE)
    systemProperty("orderflow.contracts.dir", rootDir.resolve("contracts").absolutePath)
}
