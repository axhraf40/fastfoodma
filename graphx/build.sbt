// Build optionnel (sbt package) : retirer les deux dernieres lignes de GraphXAnalysis.scala
// (appel pour spark-shell) avant de compiler, puis :
//   spark-submit --class GraphXAnalysis target/scala-2.12/fastfood-graphx_2.12-1.0.jar
name := "fastfood-graphx"
version := "1.0"
scalaVersion := "2.12.18"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core"   % "3.5.3" % "provided",
  "org.apache.spark" %% "spark-sql"    % "3.5.3" % "provided",
  "org.apache.spark" %% "spark-graphx" % "3.5.3" % "provided"
)
Compile / unmanagedSourceDirectories += baseDirectory.value
