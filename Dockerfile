# Build stage: compiles the app (including generating gRPC code from
# src/main/proto/raft.proto) inside a container that has Maven + JDK 21.
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn -q -DskipTests package

# Run stage: a much smaller image that only has a JRE + the built jar,
# not the whole Maven/JDK toolchain.
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /app/target/raft-kv-store-*.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
