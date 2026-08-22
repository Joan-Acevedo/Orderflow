rootProject.name = "orderflow"

pluginManagement {
    repositories {
        gradlePluginPortal()
        mavenCentral()
    }
}

// Los repositorios se declaran SOLO aquí. Los módulos no los repiten:
// así es imposible que un módulo resuelva dependencias de un repositorio distinto.
dependencyResolutionManagement {
    repositoriesMode = RepositoriesMode.FAIL_ON_PROJECT_REPOS
    repositories {
        mavenCentral()
    }
}

// Librerías internas compartidas. No son servicios: no se despliegan.
include("libs:common-events")
include("libs:common-messaging")
include("libs:common-testing")

// Servicios. Cada uno es una aplicación Spring Boot con su propia base de datos.
include("services:order-service")
include("services:inventory-service")
include("services:payment-service")
include("services:notification-service")
