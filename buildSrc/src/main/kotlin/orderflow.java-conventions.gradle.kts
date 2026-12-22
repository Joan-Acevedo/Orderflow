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
