# Build context is the repo root. Stages: build (jar) -> test (sbt test, run by `make spark-test`) -> runtime.
FROM eclipse-temurin:11-jdk AS build
ARG SBT_VERSION=1.10.7
RUN curl -fsSL "https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz" | tar xz -C /opt
ENV PATH=/opt/sbt/bin:$PATH
WORKDIR /build
COPY spark/project/build.properties project/
COPY spark/build.sbt .
RUN sbt update
COPY spark/src src
RUN sbt package

FROM build AS test
COPY tests/fixtures/yellow_sample.parquet src/test/resources/yellow_sample.parquet
RUN sbt test

FROM apache/spark:3.5.3 AS runtime
USER root
# Versions must match the Hadoop 3.3.4 that ships in this Spark image.
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/hadoop-aws-3.3.4.jar /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar
COPY --from=build /build/target/scala-2.12/fleet-spark_2.12-0.1.0.jar /opt/spark/app/fleet-spark.jar
USER spark
