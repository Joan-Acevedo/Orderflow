// Plugin de convención: todo lo que TODOS los módulos comparten.
// Se aplica con `id("orderflow.java-conventions")`.
// Si algo tiene que valer para todo el repo, va aquí — nunca copiado en siete build.gradle.kts.

plugins {
    `java-library`
    jacoco
    id("com.diffplug.spotless")
}

group = "com.orderflow"
version = "0.1.0-SNAPSHOT"

java {
    // Toolchain, no `sourceCompatibility`: Gradle busca (o descarga) un JDK 21 real
    // y el build es idéntico en tu máquina y en CI, sin depender del JAVA_HOME local.
    toolchain {
        languageVersion = JavaLanguageVersion.of(21)
    }
}

// Invariante 6 (RNF-10): cero bases embebidas. Con una de ellas en el classpath y sin
// spring.datasource.url, Boot arranca contra ella sin avisar. Los classpaths de compilación,
// ejecución y test de todos los módulos heredan de `implementation`: si H2, HSQLDB o Derby entran,
// directa o transitivamente, Gradle no los resuelve y el build se para con este motivo (ADR-026).
val basesEmbebidas = listOf(
    "com.h2database:h2",
    "org.hsqldb:hsqldb",
    "org.apache.derby:derby",
    "org.apache.derby:derbytools",
)
dependencies {
    constraints {
        basesEmbebidas.forEach { modulo ->
            add("implementation", modulo) {
                version { rejectAll() }
                because("invariante 6: cero bases embebidas; los tests con SQL usan Postgres en Testcontainers (ADR-026)")
            }
        }
    }
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    // -parameters: conserva los nombres de los parámetros en el bytecode.
    // Spring lo necesita para la inyección por constructor y el binding de @ConfigurationProperties.
    options.compilerArgs.addAll(listOf("-parameters", "-Xlint:all,-processing"))
}

tasks.withType<Javadoc>().configureEach {
    options.encoding = "UTF-8"
}

spotless {
    java {
        palantirJavaFormat()
        removeUnusedImports()
        trimTrailingWhitespace()
        endWithNewline()
        // Ordena y agrupa los imports igual en todo el repo
        importOrder("java", "javax", "jakarta", "org", "com", "")
    }
}

tasks.named<Test>("test") {
    useJUnitPlatform {
        // Los tests de caos son lentos y manipulan contenedores: no van en la suite normal.
        excludeTags("chaos")
    }
    testLogging {
        events("passed", "skipped", "failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
    finalizedBy(tasks.named("jacocoTestReport"))
}

// `./gradlew chaosTest` — solo los tests etiquetados con @Tag("chaos").
// Corren en un job aparte de CI porque tardan minutos.
tasks.register<Test>("chaosTest") {
    group = "verification"
    description = "Ejecuta únicamente los tests etiquetados como @Tag(\"chaos\")"
    testClassesDirs = sourceSets["test"].output.classesDirs
    classpath = sourceSets["test"].runtimeClasspath
    useJUnitPlatform {
        includeTags("chaos")
    }
    // Lo mismo que `test`: sin esto, el job `chaos` de CI acaba en BUILD SUCCESSFUL sin nombrar
    // ni un escenario, y no se distingue "pasaron los seis" de "no se ejecutó ninguno".
    testLogging {
        events("passed", "skipped", "failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
    shouldRunAfter(tasks.named("test"))
}

tasks.named<JacocoReport>("jacocoTestReport") {
    reports {
        xml.required = true   // lo consume el CI
        html.required = true  // lo lees tú
    }
}
