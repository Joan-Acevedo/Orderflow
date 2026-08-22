// El proyecto raíz no produce artefactos: solo agrega.
// La configuración compartida vive en buildSrc/src/main/kotlin/orderflow.java-conventions.gradle.kts

description = "OrderFlow — backend event-driven de procesamiento de órdenes"

tasks.register("modules") {
    group = "help"
    description = "Lista los módulos del monorepo"
    val names = subprojects.map { it.path }.sorted()
    doLast {
        println("Módulos (${names.size}):")
        names.forEach { println("  $it") }
    }
}
