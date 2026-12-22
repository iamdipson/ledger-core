FROM eclipse-temurin:21-jre
WORKDIR /app
COPY target/ledger-core-1.0.0.jar ledger.jar
USER 10001
ENTRYPOINT ["java","-Xms96m","-Xmx288m","-XX:ActiveProcessorCount=2","-jar","ledger.jar"]
