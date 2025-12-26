name := "SparkProject"
version := "1.0"
scalaVersion := "2.11.8" // 根据实验书要求使用 2.11.8 

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "1.6.1" % "provided"
)
