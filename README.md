# Distributed Document Embedding Pipeline on AWS EMR

**Author:** Preet Patel  
**Email:** ppate576@uic.edu  
**UIN:** 652965824  
**Course:** CS441 — *Engineering Distributed Objects for Cloud Computing*  
**Semester:** Fall 2025  
**University:** University of Illinois at Chicago  

**GitHub:** [Preet0504/Preet_Homework_1](https://github.com/Preet0504/Preet_Homework_1)  
**Demo Video:** [Google Drive Folder](https://drive.google.com/drive/folders/1AAI1Mgv9biY2D5rULFKVEWxGKc--5muM?usp=sharing)

This project transforms a standalone document processing script into a distributed, cloud-native Spark application running on AWS EMR.
The system ingests multiple PDF files from Amazon S3, extracts text, splits it into semantically coherent chunks, and generates embeddings using an external Ollama API hosted on a separate EC2 instance. The processed data is then written back to S3 as a Delta Lake table, enabling versioned, fault-tolerant, and query-efficient access for downstream analytics.

Unlike Homework 1, which operated locally, Homework 2 demonstrates true horizontal scalability and cluster orchestration using YARN on EMR.
It showcases how cloud storage (S3), compute (EMR), and custom services (Ollama) can integrate seamlessly through Spark’s distributed architecture.
Key challenges such as dependency version conflicts, S3A timeout misconfigurations, and Circe-Cats incompatibilities were resolved through explicit overrides and shaded assemblies.
The result is a robust, production-grade pipeline that can process large document corpora efficiently while maintaining data consistency and resilience.

---

## Overview

Homework 2 extends the single-node pipeline from Homework 1 to run on AWS EMR using Apache Spark, demonstrating distributed computing, fault tolerance, and scalable cloud storage.

- Distributed text extraction from PDFs in S3
- Chunk-based parallel embedding via Ollama API
- Results stored as a Delta Lake table on S3

---

## Architecture

### Pipeline Flow

- **PDFs in S3**: Loaded from `s3://kaizen-spark-bucket/input/`
- **Text Extraction**: Apache PDFBox parses multi-page PDFs
- **Chunking**: Text split into ~400-token segments
- **Embedding API Requests**: Executors asynchronously call Ollama REST endpoint for vector generation
- **Delta Write**: Embeddings saved to `s3://kaizen-spark-bucket/delta/embeddings/` 

## 3. Cloud Infrastructure

| Component       | Description                            |
|-----------------|----------------------------------------|
| EMR Region      | us-east-1                              |
| Release Version | emr-7.4.0                              |
| Cluster Type    | YARN, Cluster mode                     |
| Primary Node    | m5.xlarge                              |
| Core Nodes      | 2 × m5.xlarge                          |
| EBS Volume      | 32 GB gp3 per node                     |
| Log Path        | s3://kaizen-spark-bucket/emr-logs/     |
| Ollama Server   | EC2 instance in VPC, port 11434        |
| IAM Role        | Full S3 + EMR + EC2 access (no static) |

---

## 4. Build and Packaging

- **Language**: Scala 2.12.17
- **Framework**: Spark 3.5.6
- **Build Tool**: sbt-assembly
- **Libraries**: PDFBox 2.0.31, Circe 0.14.6, STTP 3.9.5, Delta 3.3.2, Cats 2.9.0

Networking:  
Ollama API runs on a separate EC2 instance within the same VPC. Security groups permit outbound HTTP (port 11434).  
IAM roles provide fine-grained S3 and EMR access (no static keys).

---

**Design Decisions:**
- Spark and Scala marked "provided" to avoid JAR duplication
- Circe & Cats shaded for namespace isolation
- Dependency overrides for Cats Core/Kernel 2.9.0
- Single fat JAR for deployment

### Build Instructions

sbt clean assembly

Generated JAR:

target/scala-2.12/Preet_Homework_2-0.1.0-assembly.jar

Upload to S3:

s3://kaizen-spark-bucket/jars/Preet_Homework_2-0.1.0-assembly.jar

Key Dependencies:
- Spark Core / SQL (3.5.6)
- Delta Lake (3.3.2)
- Circe (0.14.6)
- Cats / Cats-Effect (2.9.0 / 3.5.4)
- Apache PDFBox (2.0.31)
- Hadoop-AWS (3.3.6)

---

## 5. Spark Job Execution

- Upload libraries to HDFS (.sparkStaging)
- Launch YARN ApplicationMaster
- Initialize Spark executors
- Begin PDF read → text extract → chunk map
- Parallel Ollama API requests
- Write Delta output to S3  
- Application state = FINISHED (SUCCEEDED)

**Submission Command:**

### Spark Submit Command

sudo -u hadoop spark-submit
--class io.uic.rag.Main
--master yarn
--deploy-mode cluster
--packages io.delta:delta-spark_2.12:3.3.2
s3://kaizen-spark-bucket/jars/Preet_Homework_2-0.1.0-assembly.jar

Monitor with YARN ResourceManager UI (port 8088).

---

## 6. Functional Pipeline Stages

| Stage              | Description                                | Technology      |
|--------------------|--------------------------------------------|-----------------|
| 1. Text Extraction | Read and extract plain text                 | PDFBox          |
| 2. Chunking        | Split text into sections (~400 tokens)      | Spark           |
| 3. Embedding Gen.  | Send to Ollama REST (/api/embeddings)       | STTP + Circe    |
| 4. DF Assembly     | (doc_id, chunk_id, text, embedding) tuples | Spark SQL       |
| 5. Delta Write     | Delta Lake table written to S3              | Delta Lake      |

---

## Example Output

### Schema

root
|-- doc_id: string
|-- chunk_id: integer
|-- chunk_text: string
|-- embedding: array<float>

### Verify in S3

aws s3 ls s3://kaizen-spark-bucket/delta/embeddings/ --recursive

---

## Results

| Metric | Value |
|--------|--------|
| PDFs Processed | 11 |
| Average Chunks per PDF | ~25 |
| Total Chunks | ~300 |
| Embedding API | Ollama |
| Execution Time | ~15 minutes |
| Cluster Utilization | 2 executors × 4 vCores |
| Output Format | Delta Lake on S3 |

---

## Common Issues & Fixes

| Problem | Cause | Fix |
|----------|--------|-----|
| NumberFormatException "60s" | Invalid timeout string | Use integer milliseconds |
| Circe–Cats conflict | Version mismatch | Downgraded Circe + added overrides |
| LinkageError | Duplicate Spark libs | Mark Spark as provided |
| ClassNotFound io.circe.Decoder$ | Shading issue | Rebuilt assembly with shading |
| API Timeout | Long embedding latency | Added retry + more vCores |
| Stuck RUNNING | Large workload | Wait for executors; confirmed via YARN |

---

## Evaluation Summary

| Requirement         | Implementation                    | Status  |
|---------------------|-----------------------------------|---------|
| Distributed exec.   | Spark on EMR (YARN Cluster Mode)  | ✅      |
| S3 Input/Output     | hadoop-aws S3A Connector          | ✅      |
| API Integration     | Ollama HTTP Embeddings            | ✅      |
| Fault Tolerance     | Retries, Delta Transactions       | ✅      |
| Persistent Storage  | Delta Lake on S3                  | ✅      |
| Cloud Deployment    | sbt Assembly → Spark Submit       | ✅      |
| Result Validation   | count() & S3 inspection           | ✅      |

---

## 11. Discussion and Learning Outcomes

Key concepts reinforced:

- Data parallelism: Distributed processing across executors
- Resilient storage: Delta Lake for ACID properties and schema evolution
- Cloud integration: EMR setup, IAM, S3 buckets, and VPC networking
- Dependency management: Shading, overrides, and JAR conflict resolution
- Monitoring & debugging: Reading YARN logs, profiling Spark, executor progress

Through iterative debugging, the pipeline matured into a production-grade architecture for efficient, reliable document processing at scale.

---

## 12. Conclusion

This solution achieves all Homework 2 objectives:

- Distributed execution on EMR and YARN
- Automated text extraction and embedding generation at scale
- External API integration with resilience enhancements
- Persistent and reliable storage with Delta Lake
- Full cloud deployment and observable verification

It exemplifies how Spark, S3, and microservices can deliver horizontal scalability and fault tolerance, core to enterprise-level distributed computing.
