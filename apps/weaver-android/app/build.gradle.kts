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
// <version>-beta.<n>, with n from 1 to 98.
val betaNumber: Int? = providers.gradleProperty("weaverBeta").orNull?.let { raw ->
    val n = raw.toIntOrNull()
    require(n != null && n in 1..98) { "weaverBeta must be a number from 1 to 98, not $raw" }
    n
}

// Version code, in decimal digits:
//   ((major * 1000 + minor) * 100 + patch) * 1000 + build * 10 + abi
// build is the beta number, or 99 for the release, so each beta of a version
// gets its own code, later betas install over earlier ones, and the release
// installs over every beta of its version. abi is 0 for the universal APK and
// the bundle, 1 for armeabi-v7a and 2 for arm64-v8a. With major at most 20
// the largest code stays under Google Play's limit of 2,100,000,000.
// Examples: 0.18.2 for arm64-v8a is 1802992; 0.18.2-beta.3 universal is
// 1802030.
val baseVersionCode: Int = run {
    val core = Regex("""^(\d+)\.(\d+)\.(\d+)""").find(workspaceVersion)
        ?: error("Workspace version $workspaceVersion is not major.minor.patch")
    val (major, minor, patch) = core.destructured.toList().map { it.toInt() }
    require(major <= 20) { "Major version above 20 does not fit a version code: $workspaceVersion" }
    require(minor < 1000) { "Minor version 1000 or above does not fit a version code: $workspaceVersion" }
    require(patch < 100) { "Patch version 100 or above does not fit a version code: $workspaceVersion" }
    val build = betaNumber ?: 99
    ((major * 1000 + minor) * 100 + patch) * 1000 + build * 10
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

// The certificates Scryer may be signed with to link itself to this app:
// -Pweaver.linkCallerDigests=<sha256>[,<sha256>...], in hex. Empty recognises nobody.
val linkCallerDigests: String = providers.gradleProperty("weaver.linkCallerDigests").orNull.orEmpty()
    .split(',').map { it.trim().lowercase() }.filter { it.isNotEmpty() }
    .onEach { require(Regex("[0-9a-f]{64}").matches(it)) { "weaver.linkCallerDigests holds $it, not a SHA-256 digest in hex" } }
    .joinToString(",")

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
        debug {
            buildConfigField("String", "LINK_CALLER_DIGESTS", "\"$linkCallerDigests\"")
        }
        release {
            isMinifyEnabled = false
            buildConfigField("String", "LINK_CALLER_DIGESTS", "\"$linkCallerDigests\"")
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
