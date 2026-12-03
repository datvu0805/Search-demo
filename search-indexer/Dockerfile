FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml ./pom.xml
COPY product-service/pom.xml ./product-service/pom.xml
COPY inventory-service/pom.xml ./inventory-service/pom.xml
COPY search-indexer/pom.xml ./search-indexer/pom.xml
COPY catalog-service/pom.xml ./catalog-service/pom.xml
COPY search-indexer/src ./search-indexer/src
RUN mvn -q -pl search-indexer -am package -DskipTests

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /build/search-indexer/target/*.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
