// The Spark 3.5.3 image ships Scala 2.12.18 and Java 11; Spark itself is "provided" (the runtime image has it).
name := "fleet-spark"
version := "0.1.0"
scalaVersion := "2.12.18"
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % "3.5.3" % Provided,
  "org.scalatest" %% "scalatest" % "3.2.19" % Test
)
// The fixture is the repo's tests/fixtures/yellow_sample.parquet; the Dockerfile copies it here for the test stage.
Test / fork := true
Test / javaOptions ++= Seq("-Xmx1g", "-Dfleet.fixture=" + (baseDirectory.value / "src/test/resources/yellow_sample.parquet").getAbsolutePath)
// Every suite builds a local SparkSession; running them in parallel would start several.
Test / parallelExecution := false
