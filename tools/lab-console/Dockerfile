# syntax=docker/dockerfile:1
# Сборка lab-console. Контекст — корень репозитория (так же, как у сервисов).
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY tools/lab-console tools/lab-console
RUN --mount=type=cache,target=/root/.m2,sharing=locked mvn -B -q -f tools/lab-console/pom.xml package -DskipTests

FROM eclipse-temurin:21-jre
COPY --from=build /src/tools/lab-console/target/app.jar /app.jar
ENTRYPOINT ["java", "-XX:+UseSerialGC", "-Xmx192m", "-jar", "/app.jar"]
