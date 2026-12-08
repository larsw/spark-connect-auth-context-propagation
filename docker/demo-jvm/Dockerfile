# syntax=docker/dockerfile:1
#
# The JVM walkthrough (`make demo-jvm`) as an image, so it runs where there is no JDK or Maven: the
# offline bundle's `./demo.sh jvm`. Built from the repository root, which
# Dockerfile.dockerignore cuts down to the two Maven modules it needs.
#
# Same shape as on the host: the client library is installed into a Maven repository first, and
# the demo consumes it from there as a published artifact, not as sources.
FROM maven:3.9-eclipse-temurin-21 AS build

WORKDIR /src
COPY client-jvm/pom.xml client-jvm/pom.xml
COPY client-jvm/src     client-jvm/src
COPY demo/java/pom.xml  demo/java/pom.xml
COPY demo/java/src      demo/java/src

# The cache mount keeps ~/.m2 between builds; the jars the image needs are copied out of it.
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -q -f client-jvm/pom.xml install -DskipTests \
 && mvn -B -q -f demo/java/pom.xml package dependency:copy-dependencies \
      -DincludeScope=runtime -DoutputDirectory=/out/lib \
 && cp demo/java/target/spark-connect-propagation-demo-0.1.0.jar /out/

FROM eclipse-temurin:21-jre

COPY --from=build /out /app

# The flags demo/java/pom.xml passes through exec:exec. Spark Connect returns Arrow batches, and
# Arrow reaches into java.nio reflectively, which Java 17+ encapsulates; without them the first
# collect() fails with "Could not initialize class ...arrow.memory.util.MemoryUtil".
ENTRYPOINT ["java", \
  "--add-opens=java.base/java.nio=ALL-UNNAMED", \
  "-Dio.netty.tryReflectionSetAccessible=true", \
  "-cp", "/app/*:/app/lib/*", \
  "io.sparkconnect.propagation.demo.Demo"]
