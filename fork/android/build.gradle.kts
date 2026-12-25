plugins {
    id("com.android.application") version "9.5.3"
}

val release = providers.gradleProperty("version").getOrElse("0.0.1")
val (major, minor, patch) = release.split(".").map(String::toInt)

android {
    namespace = "net.ccbluex.izunacode"
    compileSdk = 37

    defaultConfig {
        minSdk = 26
        targetSdk = 37
        versionName = release
        versionCode = major * 100_000_000 + minor * 1_000_000 + patch
        resValue("string", "app_name", file("../name").readText().trim())
    }

    buildFeatures {
        resValues = true
    }
}

dependencies {
    implementation("com.google.androidbrowserhelper:androidbrowserhelper:2.8.0")
    implementation("com.google.android.gms:play-services-code-scanner:16.1.0")
    testImplementation(kotlin("test-junit"))
}
