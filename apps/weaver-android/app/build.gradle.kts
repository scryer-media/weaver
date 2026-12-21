// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import com.android.build.api.variant.FilterConfiguration

plugins {
    alias(libs.plugins.android.application)
}

// The app ships the Weaver release it was built from, so it takes the
// workspace version rather than keeping one of its own.
val cargoManifest = rootProject.file("../../Cargo.toml")
val workspaceVersion: String = run {
    var inPackage = false
    var found: String? = null
    for (raw in cargoManifest.readLines()) {
        val line = raw.trim()
        if (line.startsWith("[")) {
            inPackage = line == "[workspace.package]"
            continue
        }
        if (inPackage) {
            val match = Regex("""^version\s*=\s*"([^"]+)"""").find(line)
            if (match != null) {
                found = match.groupValues[1]
                break
            }
        }
    }
    found ?: error("No [workspace.package] version in $cargoManifest")
}

// A build handed out before the release: -PweaverBeta=<n> names it
// <version>-beta.<n>. Its version code stays the release's, so a later beta
// and the release itself install over it.
val betaNumber: String? = providers.gradleProperty("weaverBeta").orNull

// major.minor.patch, each part below 1000, then one decimal digit for the ABI.
val baseVersionCode: Int = run {
    val core = Regex("""^(\d+)\.(\d+)\.(\d+)""").find(workspaceVersion)
        ?: error("Workspace version $workspaceVersion is not major.minor.patch")
    val (major, minor, patch) = core.destructured
    require(minor.toInt() < 1000 && patch.toInt() < 1000) { "Version part too large: $workspaceVersion" }
    (major.toInt() * 1_000_000 + minor.toInt() * 1_000 + patch.toInt()) * 10
}

val abis = listOf("armeabi-v7a", "arm64-v8a")
val abiCodes = mapOf("armeabi-v7a" to 1, "arm64-v8a" to 2)

// The server binaries are an input, never part of the source tree:
// -PweaverNativeDir=<dir> holding <abi>/libweaver.so.
val weaverNativeDir: String? = providers.gradleProperty("weaverNativeDir").orNull
if (weaverNativeDir != null) {
    val dir = file(weaverNativeDir)
    require(dir.isDirectory) { "weaverNativeDir $dir is not a directory" }
    val present = abis.filter { File(dir, "$it/libweaver.so").isFile }
    require(present.isNotEmpty()) { "weaverNativeDir $dir holds no <abi>/libweaver.so for $abis" }
    val unknown = dir.listFiles().orEmpty().filter { it.isDirectory && it.name !in abis }
    require(unknown.isEmpty()) { "weaverNativeDir holds unsupported ABIs: ${unknown.map { it.name }}" }
}

android {
    namespace = "media.scryer.weaver"
    compileSdk = 36
    buildToolsVersion = "36.0.0"
    ndkVersion = "29.0.14206865"

    defaultConfig {
        applicationId = "media.scryer.weaver"
        minSdk = 29
        targetSdk = 36
        versionName = workspaceVersion + (betaNumber?.let { "-beta.$it" } ?: "")
        versionCode = baseVersionCode
    }

    sourceSets {
        getByName("main") {
            if (weaverNativeDir != null) jniLibs.directories.add(weaverNativeDir)
        }
    }

    splits {
        abi {
            isEnable = true
            reset()
            include(*abis.toTypedArray())
            isUniversalApk = true
        }
    }

    packaging {
        jniLibs {
            // The server runs as a process from nativeLibraryDir, so the
            // libraries are extracted at install time.
            useLegacyPackaging = true
        }
    }

    buildTypes {
        release {
            isMinifyEnabled = false
        }
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_21
        targetCompatibility = JavaVersion.VERSION_21
    }

    buildFeatures {
        buildConfig = true
    }

    lint {
        warningsAsErrors = true
        abortOnError = true
        checkReleaseBuilds = true
        lintConfig = file("lint.xml")
    }

    testOptions {
        unitTests.isReturnDefaultValues = false
    }
}

kotlin {
    jvmToolchain(21)
}

androidComponents {
    onVariants { variant ->
        variant.outputs.forEach { output ->
            val abi = output.filters.find { it.filterType == FilterConfiguration.FilterType.ABI }?.identifier
            output.versionCode.set(baseVersionCode + (abi?.let { abiCodes.getValue(it) } ?: 0))
        }
    }
}

dependencies {
    implementation(libs.androidx.core)
    implementation(libs.androidx.activity)
    implementation(libs.androidx.webkit)
    constraints {
        implementation(libs.androidx.lifecycle.runtime)
    }
    testImplementation(libs.junit)
    testImplementation(libs.json)
}
