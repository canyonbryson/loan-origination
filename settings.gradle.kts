rootProject.name = "sofi-loans-mini-platform"

include(":loan-origination-api")
include(":underwriting-worker")

project(":loan-origination-api").projectDir = file("services/loan-origination-api")
project(":underwriting-worker").projectDir = file("services/underwriting-worker")
