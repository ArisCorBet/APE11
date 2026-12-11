# Consenso: elección de coordinador con el algoritmo Bully (fase 1 de tolerancia a fallas).
# Java 21, sin Spring. Servidor HTTP con com.sun.net.httpserver.HttpServer y
# cliente con java.net.http.HttpClient (timeout 1 s). Puerto interno 8090.

# --- Etapa 1: compilar con Maven y empaquetar el jar ejecutable (shade) ---
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -q package -DskipTests

# --- Etapa 2: ejecutar con solo el JRE ---
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /build/target/consenso.jar /app/consenso.jar
EXPOSE 8090
ENTRYPOINT ["java", "-jar", "/app/consenso.jar"]
