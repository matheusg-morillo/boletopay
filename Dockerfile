# syntax=docker/dockerfile:1
FROM eclipse-temurin:21-jdk AS build
ARG MODULE
WORKDIR /build
COPY mvnw pom.xml ./
COPY .mvn .mvn
COPY shared/pom.xml shared/pom.xml
COPY payment/pom.xml payment/pom.xml
COPY balance/pom.xml balance/pom.xml
COPY settlement/pom.xml settlement/pom.xml
COPY mock-settlement/pom.xml mock-settlement/pom.xml
COPY all-in-one/pom.xml all-in-one/pom.xml
RUN --mount=type=cache,target=/root/.m2 chmod +x mvnw && ./mvnw -q -B -pl ${MODULE} -am dependency:go-offline
COPY shared/src shared/src
COPY payment/src payment/src
COPY balance/src balance/src
COPY settlement/src settlement/src
COPY mock-settlement/src mock-settlement/src
RUN --mount=type=cache,target=/root/.m2 ./mvnw -q -B -pl ${MODULE} -am -DskipTests package

FROM eclipse-temurin:21-jre
ARG MODULE
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
WORKDIR /app
# The JDK caches a failed DNS lookup for 10s (networkaddress.cache.negative.ttl in java.security). While
# a peer container is stopped, Docker DNS answers NXDOMAIN for its name, so callers kept failing for
# seconds after it was back. Never cache failures. This must be the security property: java.security
# sets it, and it wins over the -Dsun.net.inetaddr.negative.ttl system property.
RUN printf 'networkaddress.cache.negative.ttl=0\n' > /app/dns.security
COPY --from=build /build/${MODULE}/target/${MODULE}-0.0.1-exec.jar /app/app.jar
EXPOSE 8080
ENTRYPOINT ["java","-Djava.security.properties=/app/dns.security","-jar","/app/app.jar"]
