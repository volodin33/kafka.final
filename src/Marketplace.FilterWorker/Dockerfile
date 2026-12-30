FROM apache/kafka:4.3.1@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837 AS kafka
FROM eclipse-temurin:21-jdk-alpine@sha256:c07bb82e004a166b5d3d63b84ad70e2e822f228505e2e0c0b8dfdc2890d22f13 AS build
WORKDIR /src
COPY *.java ./
RUN --mount=from=kafka,source=/opt/kafka/libs,target=/libs javac -cp '/libs/*' -d /classes *.java

FROM kafka
COPY --from=build /classes /app
ENTRYPOINT ["java", "-Xmx128m", "-cp", "/app:/opt/kafka/libs/*", "marketplace.filter.FilterWorker"]
