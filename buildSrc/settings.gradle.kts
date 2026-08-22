// buildSrc es una build independiente: necesita declarar sus propios repositorios
// y reutilizar el mismo version catalog para no duplicar versiones.
dependencyResolutionManagement {
    repositories {
        gradlePluginPortal()
        mavenCentral()
    }
    versionCatalogs {
        create("libs") {
            from(files("../gradle/libs.versions.toml"))
        }
    }
}
