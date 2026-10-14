FROM eclipse-temurin:17-jre
WORKDIR /app
COPY target/event-producer-1.0.0-SNAPSHOT.jar app.jar
USER 1001
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
