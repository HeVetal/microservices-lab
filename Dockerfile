# syntax=docker/dockerfile:1
# Один и тот же build-стейдж собирает все модули (BuildKit кэширует его для всех трёх сервисов),
# финальный образ берёт jar нужного модуля по аргументу MODULE.
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -DskipTests package

FROM eclipse-temurin:21-jre
ARG MODULE
COPY --from=build /src/${MODULE}/target/app.jar /app.jar
ENTRYPOINT ["java", "-XX:+UseSerialGC", "-Xmx256m", "-jar", "/app.jar"]
