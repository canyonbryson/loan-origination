FROM gradle:8.7.0-jdk17 AS builder
WORKDIR /workspace
COPY . .
RUN gradle --no-daemon :underwriting-worker:clean :underwriting-worker:bootJar

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=builder /workspace/services/underwriting-worker/build/libs/*.jar app.jar
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
