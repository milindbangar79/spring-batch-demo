# Build
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src ./src
RUN mvn -q -B package -DskipTests

# Run
FROM eclipse-temurin:21-jre
RUN useradd --uid 1000 --create-home batch && mkdir /data && chown batch /data
USER 1000
WORKDIR /app
COPY --from=build /src/target/spring-batch-demo-*.jar /app/app.jar
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
