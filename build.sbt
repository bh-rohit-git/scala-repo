ThisBuild / scalaVersion := "2.12.18"
ThisBuild / version      := "0.3.7"

lazy val root = (project in file("."))
  .settings(
    name := "raw-ingestion",
    libraryDependencies ++= Seq(
      "io.delta" %% "delta-spark" % "3.2.0" % Provided,
      "org.apache.spark" %% "spark-sql" % "3.5.0" % Provided,
    ),
    Compile / run / mainClass := Some("com.acme.RawIngestionJob"),
  )
