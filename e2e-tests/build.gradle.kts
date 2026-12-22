plugins {
    id("orderflow.java-conventions")
}

// Módulo de solo test: no tiene `src/main` y no se despliega — el jar que genera la convención
// sale vacío. Depende de los tres servicios para arrancarlos en el mismo proceso (§7.1).
dependencies {
    val bom = platform(libs.spring.boot.bom)
    testImplementation(bom)

    testImplementation(project(":services:order-service"))
    testImplementation(project(":services:inventory-service"))
    testImplementation(project(":services:payment-service"))
    testImplementation(project(":libs:common-testing"))
    // Los nombres de cola y de DLQ salen de la topología, no de literales copiados en el test.
    testImplementation(project(":libs:common-messaging"))
    // La suite de caos lee los contadores de cada servicio (duplicados, fallos, reintentos).
    // common-messaging lo usa como `implementation`, así que no llega al classpath de compilación.
    testImplementation("io.micrometer:micrometer-core")
    // La pila guarda en memoria los spans de los tres servicios (ADR-019). Los servicios traen el SDK
    // solo en ejecución, así que el `SpanExporter` y el `SpanData` se declaran aquí para compilar.
    testImplementation("io.opentelemetry:opentelemetry-sdk-trace")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    // El test habla con order-service por HTTP de verdad. spring-web llega al classpath de
    // ejecución por el propio servicio, pero como dependencia `implementation` suya no está en
    // el de compilación: TestRestTemplate y ResponseEntity se declaran aquí.
    testImplementation("org.springframework:spring-web")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

// Los tres servicios comparten el classpath de este módulo, y con él dos recursos que en
// producción están separados: `application.yml` (solo el primero de la ruta gana) y
// `db/migration` (Flyway escanea TODAS las entradas del classpath y encontraría tres
// `V1__esquema_inicial.sql`, que aborta con "Found more than one migration with version 1").
//
// La separación se restaura apuntando cada contexto a los recursos de SU módulo. Las rutas se
// pasan desde aquí porque Gradle es quien sabe dónde quedaron; el harness solo las lee.
listOf("order", "inventory", "payment").forEach { servicio ->
    val recursos = project(":services:$servicio-service")
        .layout
        .buildDirectory
        .dir("resources/main")
        .get()
        .asFile
        .absolutePath
    tasks.withType<Test>().configureEach {
        // La dependencia va por ruta de tarea; la ruta de arriba sí es un acceso cruzado en
        // configuración, que funciona pero es lo que impide activar la configuration cache.
        dependsOn(":services:$servicio-service:processResources")
        systemProperty("orderflow.e2e.resources.$servicio", recursos)
    }
}
