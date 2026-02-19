FROM gradle:8.7.0-jdk17 AS builder
WORKDIR /workspace
COPY . .
RUN gradle --no-daemon :loan-origination-api:clean :loan-origination-api:bootJar

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=builder /workspace/services/loan-origination-api/build/libs/*.jar app.jar
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
