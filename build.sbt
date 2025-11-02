ThisBuild / scalaVersion := "2.12.17"
ThisBuild / organization := "io.uic"
ThisBuild / version      := "0.1.0"

lazy val root = (project in file("."))
  .settings(
    name := "Preet_Homework_2",

    libraryDependencies ++= Seq(
      // Hadoop AWS connector
      "org.apache.hadoop" % "hadoop-aws" % "3.3.6",

      // Spark (provided by EMR)
      "org.apache.spark" %% "spark-core" % "3.5.6" % "provided",
      "org.apache.spark" %% "spark-sql"  % "3.5.6" % "provided",
      "org.scala-lang"   %  "scala-library" % scalaVersion.value % "provided",

      // Delta Lake
      "io.delta" %% "delta-spark" % "3.3.2",

      // Lucene (local retrieval)
      "org.apache.lucene" % "lucene-core"            % "9.10.0",
      "org.apache.lucene" % "lucene-analysis-common" % "9.10.0",

      // PDF extraction
      "org.apache.pdfbox" % "pdfbox" % "2.0.31",

      // HTTP + JSON (Circe + STTP)
      "com.softwaremill.sttp.client3" %% "core"  % "3.9.5",
      "com.softwaremill.sttp.client3" %% "circe" % "3.9.5",
      "io.circe" %% "circe-core"      % "0.14.6",
      "io.circe" %% "circe-generic"   % "0.14.6",
      "io.circe" %% "circe-parser"    % "0.14.6",

      // Config & logging
      "com.typesafe" % "config" % "1.4.3",
      "ch.qos.logback" % "logback-classic" % "1.5.6" % "provided",

      // Tests
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),

    // Force correct Cats versions for Circe compatibility
    dependencyOverrides ++= Seq(
      "org.typelevel" %% "cats-core" % "2.9.0",
      "org.typelevel" %% "cats-kernel" % "2.9.0",
      "org.typelevel" %% "cats-effect" % "3.5.4"
    ),


    javaOptions ++= Seq("-Xmx4G", "-Xms2G"),
    scalacOptions ++= Seq("-deprecation", "-feature"),
    javacOptions  ++= Seq("--release", "17"),

    // Assembly (for EMR)
    Compile / run / mainClass := Some("io.uic.rag.Main"),
    assembly / mainClass      := Some("io.uic.rag.Main"),
    assembly / assemblyJarName := s"${name.value}-${version.value}-assembly.jar",
    Test / parallelExecution := false,
    assembly / test := {},

    // Clean merge strategy
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", _ @ _*) => MergeStrategy.discard
      case _ => MergeStrategy.first
    },

    assemblyShadeRules in assembly := Seq(
      ShadeRule.rename("io.circe.**" -> "shade.io.circe.@1").inAll,
      ShadeRule.rename("cats.**" -> "shade.cats.@1").inAll,
      ShadeRule.rename("org.typelevel.**" -> "shade.org.typelevel.@1").inAll
    ),

    assembly / assemblyExcludedJars := {
    val cp = (assembly / fullClasspath).value
    cp.filter(_.data.getName.startsWith("scala-library"))
    },

    assembly / assemblyOption := {
    val previous = (assembly / assemblyOption).value
    previous.withIncludeScala(false).withIncludeDependency(true)
    }

  )
