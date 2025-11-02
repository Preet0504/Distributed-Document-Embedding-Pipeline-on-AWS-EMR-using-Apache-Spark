# Distributed Document Embedding Pipeline on AWS EMR

This project implements a distributed document embedding pipeline using Apache Spark on AWS EMR, integrating document parsing, embedding generation, and cloud-based data storage through an end-to-end architecture.

---

## Overview

The system processes PDF documents stored in Amazon S3, extracts and chunks text, generates embeddings via an external model (Ollama), and stores results as a Delta Lake table back in S3.  
It demonstrates distributed data processing, cloud architecture, and resilient pipeline design.

Course: CS441 — Distributed Objects for Cloud Computing  
Author: Preet  
Date: November 2025

---

## Architecture

### Data Flow

1. Input Source (Amazon S3) – PDFs are uploaded to s3://kaizen-spark-bucket/input/.
2. Distributed Processing (AWS EMR) – Spark on YARN parallelizes reading, text extraction, and chunking.
3. Embedding Generation (Ollama API) – Each text chunk is sent to the Ollama server for vector embeddings.
4. Storage (Delta Lake + S3) – Output embeddings are written to s3://kaizen-spark-bucket/delta/embeddings/ in Delta format.

### Technologies

- AWS EMR (Spark 3.5.6 on YARN)
- Amazon S3
- Ollama API (EC2-hosted)
- Delta Lake 3.3.2
- Scala 2.12.17
- Hadoop-AWS, PDFBox, Circe, STTP

---

## AWS Setup

| Parameter | Value |
|------------|--------|
| Region | us-east-1 |
| EMR Release | emr-7.4.0 |
| Cluster Type | YARN (Cluster mode) |
| Instance Type | m5.xlarge |
| Nodes | 1 primary, 2 core |
| EBS Volume | 32 GB gp3 per node |
| Logs | s3://kaizen-spark-bucket/emr-logs/ |

Networking:  
Ollama API runs on a separate EC2 instance within the same VPC. Security groups permit outbound HTTP (port 11434).  
IAM roles provide fine-grained S3 and EMR access (no static keys).

---

## Build and Packaging

### Requirements
- Scala 2.12.17  
- sbt 1.9+  
- JDK 11+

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

## Running on EMR

### Spark Submit Command

sudo -u hadoop spark-submit
--class io.uic.rag.Main
--master yarn
--deploy-mode cluster
--packages io.delta:delta-spark_2.12:3.3.2
s3://kaizen-spark-bucket/jars/Preet_Homework_2-0.1.0-assembly.jar

Monitor progress via YARN ResourceManager UI (:8088).

---

## Data Pipeline Stages

1. Text Extraction – Read and extract text using PDFBox.  
2. Chunking – Split into ~400-token chunks respecting embedding input limits.  
3. Embedding Generation – HTTP POST requests to Ollama; retries on failure.  
4. DataFrame Creation – Store (doc_id, chunk_id, chunk_text, embedding).  
5. Output Storage – Persist to Delta Lake on S3.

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

| Requirement | Implementation | Status |
|--------------|----------------|---------|
| Distributed execution | EMR Spark on YARN | ✅ |
| S3 Integration | S3A Connector | ✅ |
| External API Calls | Ollama HTTP API | ✅ |
| Fault Handling | Retry logic + exception capture | ✅ |
| Delta Lake Storage | Persistent, ACID-compliant | ✅ |
| Deployment | sbt assembly + spark-submit | ✅ |

---

## Conclusion

This project delivers a scalable, fault-tolerant document embedding system integrating distributed computing and cloud-native data engineering. It showcases hands-on expertise with AWS EMR, Spark, Delta Lake, and external model APIs, fulfilling all the distributed pipeline and cloud deployment requirements of Homework 2.
