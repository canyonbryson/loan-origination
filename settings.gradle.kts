rootProject.name = "sofi-loans-mini-platform"

include(":loan-origination-api")
include(":underwriting-worker")
include(":fraud-service")
include(":notification-service")
include(":event-ledger-service")
include(":application-joiner")

project(":loan-origination-api").projectDir = file("services/loan-origination-api")
project(":underwriting-worker").projectDir = file("services/underwriting-worker")
project(":fraud-service").projectDir = file("services/fraud-service")
project(":notification-service").projectDir = file("services/notification-service")
project(":event-ledger-service").projectDir = file("services/event-ledger-service")
project(":application-joiner").projectDir = file("services/application-joiner")
