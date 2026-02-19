FROM gradle:8.7.0-jdk17 AS builder
WORKDIR /workspace
COPY . .
RUN gradle --no-daemon :notification-service:clean :notification-service:bootJar

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=builder /workspace/services/notification-service/build/libs/*.jar app.jar
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
