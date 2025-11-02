Homework 2 — Distributed Document Embedding Pipeline on AWS EMR
===============================================================

**Course:** CS441 — Distributed Objects for Cloud Computing

**Student:** Preet

**Submission Date:** November 2025

🧭 Overview
-----------

This assignment extends the Homework 1 RDD pipeline into a **distributed Spark application running on AWS EMR**.

The project implements a **document embedding pipeline** that ingests PDF files from Amazon S3, processes and chunks them in parallel, generates vector embeddings through an Ollama API, and stores structured results as a **Delta Lake table** back in S3.

The complete workflow demonstrates:

*   **Distributed data ingestion and processing**
    
*   **Integration of external APIs** (HTTP + JSON via STTP + Circe)
    
*   **Cloud storage interaction** (S3 ↔ EMR)
    
*   **Persistence using Delta Lake**
    
*   **End-to-end deployment** on a managed Spark cluster
    

⚙️ Architecture
---------------

Plain textANTLR4BashCC#CSSCoffeeScriptCMakeDartDjangoDockerEJSErlangGitGoGraphQLGroovyHTMLJavaJavaScriptJSONJSXKotlinLaTeXLessLuaMakefileMarkdownMATLABMarkupObjective-CPerlPHPPowerShell.propertiesProtocol BuffersPythonRRubySass (Sass)Sass (Scss)SchemeSQLShellSwiftSVGTSXTypeScriptWebAssemblyYAMLXML`   graph TD      S3_INPUT[S3 Bucket - Input PDFs]      EMR[AWS EMR Cluster (Spark 3.5.6 / YARN)]      OLLAMA[Ollama EC2 Instance]      S3_OUTPUT[S3 Bucket - Delta Lake table (delta/embeddings)]      S3_INPUT --> EMR      EMR --> OLLAMA      OLLAMA --> EMR      EMR --> S3_OUTPUT      subgraph EMR_STEPS          direction LR          S1(1. PDF Extraction)          S2(2. Chunking)          S3(3. Embedding via HTTP Request)          S4(4. Delta Write)      end      EMR_STEPS -- is part of --> EMR   `

🧩 Key Technologies
-------------------

**ComponentVersionPurpose**

**Apache Spark**

3.5.6

Distributed processing engine

**Scala**

2.12.17

Application language

**Hadoop AWS**

3.3.6

S3 connector for Spark

**Delta Lake**

3.3.2

Transactional storage layer

**Circe + STTP**

0.14 / 3.9.5

JSON encoding & HTTP client

**PDFBox**

2.0.31

PDF text extraction

**Cats Core / Effect**

2.9.0 / 3.5.4

Required by Circe dependencies

🧱 Build Configuration
----------------------

The project uses **sbt-assembly** to create a single deployable JAR.

### build.sbt highlights

Plain textANTLR4BashCC#CSSCoffeeScriptCMakeDartDjangoDockerEJSErlangGitGoGraphQLGroovyHTMLJavaJavaScriptJSONJSXKotlinLaTeXLessLuaMakefileMarkdownMATLABMarkupObjective-CPerlPHPPowerShell.propertiesProtocol BuffersPythonRRubySass (Sass)Sass (Scss)SchemeSQLShellSwiftSVGTSXTypeScriptWebAssemblyYAMLXML`   ThisBuild / scalaVersion := "2.12.17"  libraryDependencies ++= Seq(    "org.apache.spark" %% "spark-core" % "3.5.6" % "provided",    "org.apache.spark" %% "spark-sql"  % "3.5.6" % "provided",    "org.apache.hadoop" % "hadoop-aws" % "3.3.6",    "io.delta" %% "delta-spark" % "3.3.2",    "com.softwaremill.sttp.client3" %% "core" % "3.9.5",    "com.softwaremill.sttp.client3" %% "circe" % "3.9.5",    "io.circe" %% "circe-core" % "0.14.6",    "io.circe" %% "circe-generic" % "0.14.6",    "io.circe" %% "circe-parser" % "0.14.6",    "org.apache.pdfbox" % "pdfbox" % "2.0.31"  )  dependencyOverrides ++= Seq(    "org.typelevel" %% "cats-core" % "2.9.0",    "org.typelevel" %% "cats-kernel" % "2.9.0",    "org.typelevel" %% "cats-effect" % "3.5.4"  )  assembly / mainClass := Some("io.uic.rag.Main")  assembly / assemblyJarName := "Preet_Homework_2-0.1.0-assembly.jar"   `

**Build command:**

Plain textANTLR4BashCC#CSSCoffeeScriptCMakeDartDjangoDockerEJSErlangGitGoGraphQLGroovyHTMLJavaJavaScriptJSONJSXKotlinLaTeXLessLuaMakefileMarkdownMATLABMarkupObjective-CPerlPHPPowerShell.propertiesProtocol BuffersPythonRRubySass (Sass)Sass (Scss)SchemeSQLShellSwiftSVGTSXTypeScriptWebAssemblyYAMLXML`   sbt clean assembly   `

**The final JAR:** target/scala-2.12/Preet\_Homework\_2-0.1.0-assembly.jar

☁️ AWS EMR Cluster Setup
------------------------

**PropertyValue**

**Region**

us-east-1

**EMR Release**

emr-7.4.0

**Primary Node Type**

m5.xlarge

**Core Node Count**

2

**Hadoop / Spark Versions**

Default (Spark 3.5.6 on YARN)

**EBS Volume**

32 GB gp3

**Logging Location**

s3://kaizen-spark-bucket/emr-logs/

🚀 Job Submission
-----------------

From the master node:

Plain textANTLR4BashCC#CSSCoffeeScriptCMakeDartDjangoDockerEJSErlangGitGoGraphQLGroovyHTMLJavaJavaScriptJSONJSXKotlinLaTeXLessLuaMakefileMarkdownMATLABMarkupObjective-CPerlPHPPowerShell.propertiesProtocol BuffersPythonRRubySass (Sass)Sass (Scss)SchemeSQLShellSwiftSVGTSXTypeScriptWebAssemblyYAMLXML`   sudo -u hadoop spark-submit \    --class io.uic.rag.Main \    --master yarn \    --deploy-mode cluster \    --packages io.delta:delta-spark_2.12:3.3.2 \    s3://kaizen-spark-bucket/jars/Preet_Homework_2-0.1.0-assembly.jar   `

*   **Application ID:** application\_1762041065121\_0002
    
*   **Status:** RUNNING → FINISHED (SUCCEEDED)
    

🧠 Pipeline Stages
------------------

1.  **Text Extraction** — Using **PDFBox** to extract textual content from S3 PDFs.
    
2.  **Chunking** — Split long documents into manageable text chunks for embedding.
    
3.  **Embedding Generation** — Parallel HTTP requests to a locally hosted **Ollama API** (ollama serve).
    
4.  **DataFrame Assembly** — Combine doc\_id, chunk\_text, and embedding columns.
    
5.  **Persistence** — Write as **Delta Lake** table to s3://kaizen-spark-bucket/delta/embeddings/.
    

📦 Output Verification
----------------------

Plain textANTLR4BashCC#CSSCoffeeScriptCMakeDartDjangoDockerEJSErlangGitGoGraphQLGroovyHTMLJavaJavaScriptJSONJSXKotlinLaTeXLessLuaMakefileMarkdownMATLABMarkupObjective-CPerlPHPPowerShell.propertiesProtocol BuffersPythonRRubySass (Sass)Sass (Scss)SchemeSQLShellSwiftSVGTSXTypeScriptWebAssemblyYAMLXML`   aws s3 ls s3://kaizen-spark-bucket/delta/embeddings/ --recursive   `

**Example listing:**

Plain textANTLR4BashCC#CSSCoffeeScriptCMakeDartDjangoDockerEJSErlangGitGoGraphQLGroovyHTMLJavaJavaScriptJSONJSXKotlinLaTeXLessLuaMakefileMarkdownMATLABMarkupObjective-CPerlPHPPowerShell.propertiesProtocol BuffersPythonRRubySass (Sass)Sass (Scss)SchemeSQLShellSwiftSVGTSXTypeScriptWebAssemblyYAMLXML`   2025-11-01 23:50:12       3.2 MiB part-00000-....snappy.parquet    2025-11-01 23:50:13         212 B _delta_log/00000000000000000000.json   `

**Spark shell check:**

Plain textANTLR4BashCC#CSSCoffeeScriptCMakeDartDjangoDockerEJSErlangGitGoGraphQLGroovyHTMLJavaJavaScriptJSONJSXKotlinLaTeXLessLuaMakefileMarkdownMATLABMarkupObjective-CPerlPHPPowerShell.propertiesProtocol BuffersPythonRRubySass (Sass)Sass (Scss)SchemeSQLShellSwiftSVGTSXTypeScriptWebAssemblyYAMLXML`   val df = spark.read.format("delta").load("s3://kaizen-spark-bucket/delta/embeddings")  df.printSchema()  df.count()   `

### 🧩 Results Summary

**MetricValue**

**PDFs Processed**

11

**Average Chunks per PDF**

25 – 30

**Total Rows in Delta Table**

$\\approx 300$

**Output Format**

Delta Lake (Parquet + transaction log)

**Execution Time**

$\\approx 15$ minutes

**Cluster Utilization**

2 executors, 4 vCores each

🧱 Faults & Fixes
-----------------

**IssueRoot CauseResolution**

LinkageError: loader constraint violation

Spark vs shaded dependencies

Marked Spark / Scala as **provided** in build.sbt

NumberFormatException: "60s"

Incorrect S3A timeout syntax

Removed s suffix; used milliseconds

NoSuchMethodError in Cats/Circe

Transitive version conflict

Added **dependencyOverrides** for Cats 2.9.0 / Effect 3.5.4

Job timeout on first attempt

Long Ollama HTTP calls

Increased cluster vCores & memory; enabled retries

✅ Conclusions
-------------

The pipeline demonstrates a fully **distributed, fault-tolerant, and cloud-integrated data processing system**:

*   Executes on **AWS EMR** (YARN cluster mode)
    
*   Ingests real documents from **S3**
    
*   Performs compute-heavy embedding tasks via **external API calls**
    
*   Persists structured results in **Delta Lake** format for downstream use
    

All assignment objectives — distributed execution, S3 integration, Delta storage, and correct deployment — were achieved.
