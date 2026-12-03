# Build catalog-service trong Docker (không cần cài Maven ở máy).
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml ./pom.xml
COPY product-service/pom.xml ./product-service/pom.xml
COPY inventory-service/pom.xml ./inventory-service/pom.xml
COPY search-indexer/pom.xml ./search-indexer/pom.xml
COPY catalog-service/pom.xml ./catalog-service/pom.xml
COPY catalog-service/src ./catalog-service/src
RUN mvn -q -pl catalog-service -am package -DskipTests

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /build/catalog-service/target/*.jar app.jar
EXPOSE 8085
ENTRYPOINT ["java", "-jar", "app.jar"]
