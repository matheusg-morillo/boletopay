FROM eclipse-temurin:21-jdk AS build
WORKDIR /build
COPY mvnw pom.xml ./
COPY shared/pom.xml shared/pom.xml
COPY payment/pom.xml payment/pom.xml
COPY balance/pom.xml balance/pom.xml
COPY settlement/pom.xml settlement/pom.xml
COPY mock-settlement/pom.xml mock-settlement/pom.xml
COPY all-in-one/pom.xml all-in-one/pom.xml
COPY .mvn .mvn
RUN chmod +x mvnw && ./mvnw -q -B dependency:go-offline
COPY shared/src shared/src
COPY payment/src payment/src
COPY balance/src balance/src
COPY settlement/src settlement/src
COPY mock-settlement/src mock-settlement/src
COPY all-in-one/src all-in-one/src
RUN ./mvnw -q -B -DskipTests package

FROM eclipse-temurin:21-jre
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /build/all-in-one/target/all-in-one-0.0.1.jar /app/app.jar
EXPOSE 8080
ENTRYPOINT ["java","-jar","/app/app.jar"]
