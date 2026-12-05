// News-to-Social Spread Tracker - Spark jobs (Scala)
// Versions are pinned so every team member builds the same thing.

ThisBuild / scalaVersion := "2.13.18"   // Spark 4.2.0 is built with Scala 2.13
ThisBuild / organization := "nts"
ThisBuild / version      := "0.1.0"

val sparkVersion = "4.2.0"

lazy val root = (project in file("."))
  .settings(
    name := "news-to-social",
    libraryDependencies ++= Seq(
      // "provided": spark-submit supplies these at run time from your Spark 4.2.0 install
      "org.apache.spark" %% "spark-sql"   % sparkVersion % "provided",
      "org.apache.spark" %% "spark-mllib" % sparkVersion % "provided",  // MinHashLSH
      // Kafka connector: compile against it here; scripts/run_spark.bat adds it at run time with --packages
      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion % "provided"
    ),
    scalacOptions ++= Seq("-deprecation", "-feature")
  )
