# syntax=docker/dockerfile:1
FROM clojure:temurin-21-lein-2.11.2-alpine AS build
WORKDIR /build

COPY project.clj .
RUN lein deps

COPY src ./src
RUN lein uberjar

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=build /build/target/app.jar ./app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
