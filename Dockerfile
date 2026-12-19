# syntax=docker/dockerfile:1.7

FROM eclipse-temurin:25-jdk AS builder
WORKDIR /build

COPY pom.xml mvnw ./
COPY .mvn ./.mvn
RUN chmod +x mvnw && ./mvnw -B -ntp -Dmaven.repo.local=/root/.m2/repository dependency:go-offline

COPY src ./src
RUN ./mvnw -B -ntp -Dmaven.repo.local=/root/.m2/repository package -DskipTests

FROM eclipse-temurin:25-jre
WORKDIR /app

RUN groupadd --system runledger && useradd --system --gid runledger runledger
COPY --from=builder --chown=runledger:runledger /build/target/runledger-*.jar /app/runledger.jar

USER runledger
EXPOSE 8080

# JDK 25 ZGC is generational by default (JEP 474/490); do NOT pass removed -XX:+ZGenerational.
ENV JAVA_OPTS="-XX:+UseZGC -XX:+ExitOnOutOfMemoryError -Xms256m -Xmx512m"

# eclipse-temurin:25-jre ships without curl/wget; use bash /dev/tcp to probe Actuator health natively.
HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=3 \
  CMD ["bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/8080 && printf 'GET /actuator/health HTTP/1.1\\r\\nHost: localhost\\r\\nConnection: close\\r\\n\\r\\n' >&3 && head -n 1 <&3 | grep -q ' 200 '"]

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/runledger.jar"]
