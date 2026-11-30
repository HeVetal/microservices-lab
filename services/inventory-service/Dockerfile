# syntax=docker/dockerfile:1
# Сборка inventory-service. Контекст — корень репозитория: кроме сервиса нужна библиотека lab-platform.
# В настоящем проекте она лежала бы в Nexus/Artifactory, а здесь собирается и ставится в локальный .m2.
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY platform/lab-platform platform/lab-platform
RUN --mount=type=cache,target=/root/.m2,sharing=locked mvn -B -q -f platform/lab-platform/pom.xml install -DskipTests
COPY services/inventory-service services/inventory-service
RUN --mount=type=cache,target=/root/.m2,sharing=locked mvn -B -q -f services/inventory-service/pom.xml package -DskipTests

FROM eclipse-temurin:21-jre
COPY --from=build /src/services/inventory-service/target/app.jar /app.jar
ENTRYPOINT ["java", "-XX:+UseSerialGC", "-Xmx256m", "-jar", "/app.jar"]
