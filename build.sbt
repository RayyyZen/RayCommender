
/***** DEFINE THESE PARAMS *****/
val projectName = "project"
val outputJarName = "project.jar"
/*******************************/

val scalaVer = "2.13.16"
val sparkVer = "4.0.0"

name := projectName
version := "0.1-SNAPSHOT"
organization := "org.example"

ThisBuild / scalaVersion := scalaVer

val sparkDependencies = Seq(
  "org.apache.spark" %% "spark-sql" % sparkVer % "provided",
  // Not provided: the Kafka connector is not part of the Spark distribution, so it is packaged in the jar
  // Hadoop is excluded: the Spark cluster already provides it (saves ~48 MB)
  ("org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVer)
    .excludeAll(ExclusionRule(organization = "org.apache.hadoop"))
)

// Several dependencies contain the same META-INF files: the service files must be merged (they register the "kafka" source)
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", "services", _*) => MergeStrategy.concat
  case PathList("META-INF", _*)             => MergeStrategy.discard
  case _                                    => MergeStrategy.first
}

lazy val root = (project in file(".")).
  settings(
    libraryDependencies ++= sparkDependencies
  )

// make run command include the provided dependencies
Compile / run  := Defaults.runTask(Compile / fullClasspath,
  Compile / run / mainClass,
  Compile / run / runner
).evaluated

// stays inside the sbt console when we press "ctrl-c" while a Spark program executes with "run" or "runMain"
Compile / run / fork := true
Global / cancelable := true

// exclude Scala library from assembly
assembly / assemblyOption := (assembly / assemblyOption).value.withIncludeScala(false)

// creates the jar in the root folder
assembly / assemblyOutputPath := file(outputJarName)