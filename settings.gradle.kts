pluginManagement {
    repositories {
        gradlePluginPortal()
        mavenCentral()
    }
}

dependencyResolutionManagement {
    repositoriesMode.set(RepositoriesMode.FAIL_ON_PROJECT_REPOS)
    repositories {
        mavenCentral()
    }
}

rootProject.name = "dlt-vicissitudes-lab"

include(
    "apps:order-producer",
    "apps:payment-consumer",
    "apps:dlt-operations",
    "apps:provider-simulator",
    "libs:event-contracts",
    "libs:observability-common",
    "libs:test-support",
    "libs:kafka-common",
)
