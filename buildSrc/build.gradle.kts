plugins {
    `kotlin-dsl`
}

dependencies {
    // Los plugins que usa el plugin de convención se declaran como dependencias normales.
    // La versión sale del mismo version catalog que el resto del build.
    implementation("com.diffplug.spotless:spotless-plugin-gradle:${libs.versions.spotless.get()}")
}
