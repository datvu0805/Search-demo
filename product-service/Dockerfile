# Build product-service bằng Maven trong Docker (máy bạn không cần cài Maven).
# Context là thư mục gốc Search-demo nên COPY được cả pom cha.
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml ./pom.xml
# Copy pom của cả 3 module để Maven reactor (-pl ... -am) tìm đủ (chỉ biên dịch module này + parent)
COPY product-service/pom.xml ./product-service/pom.xml
COPY inventory-service/pom.xml ./inventory-service/pom.xml
COPY search-indexer/pom.xml ./search-indexer/pom.xml
COPY catalog-service/pom.xml ./catalog-service/pom.xml
COPY product-service/src ./product-service/src
# Copy proto dùng chung (inventory.proto) sang để biên dịch gRPC client
RUN mvn -q -pl product-service -am package -DskipTests

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /build/product-service/target/*.jar app.jar
EXPOSE 8081
ENTRYPOINT ["java", "-jar", "app.jar"]
