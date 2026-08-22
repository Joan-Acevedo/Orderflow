plugins {
    id("orderflow.java-conventions")
    alias(libs.plugins.spring.boot)
}

dependencies {
    val bom = platform(libs.spring.boot.bom)
    implementation(bom)
    testImplementation(bom)

    implementation("org.springframework.boot:spring-boot-starter")
    implementation("org.springframework.boot:spring-boot-starter-actuator")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation(project(":libs:common-testing"))
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
