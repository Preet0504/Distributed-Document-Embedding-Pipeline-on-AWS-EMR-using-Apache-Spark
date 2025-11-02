package io.uic.rag

import org.apache.spark.sql.{Encoders, SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.sql.expressions.Window
import io.delta.tables.DeltaTable

import io.uic.rag.pdf.PdfUtils
import io.uic.rag.chunk.Chunker
import io.uic.rag.embed.OllamaClient
import java.security.MessageDigest
import java.time.{Duration, Instant}
import java.nio.charset.StandardCharsets

// Data models
case class ChunkRow(docId: String, contentHash: String, chunkIx: Int, chunkId: String, chunk: String)
case class EmbeddedChunk(docId: String, contentHash: String, chunkIx: Int, chunkId: String, chunk: String, embedding: Array[Float], modelVer: String = "mxbai-large-v1")

object Main {

  // Utility for stable chunk hashing
  val chunkHash = udf((docId: String, chunk: String) => {
    val md = MessageDigest.getInstance("SHA-256")
    val input = s"$docId:$chunk"
    md.digest(input.getBytes("UTF-8")).map("%02x".format(_)).mkString
  })

  def main(args: Array[String]): Unit = {

    // --- Spark Session ---
    val spark = SparkSession.builder()
      .appName("Preet_Homework_2")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
      .config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
      .config("spark.hadoop.fs.s3a.path.style.access", "true")
      .getOrCreate()

    import spark.implicits._
    val s3Base = "s3a://kaizen-spark-bucket"
    val start = Instant.now()
    val modelVersion = "mxbai-large-v1"

    // --- Utility to ensure Delta tables exist ---
    def ensureDeltaTable(path: String, schemaDF: DataFrame): Unit = {
      import org.apache.spark.sql.SaveMode
      if (!DeltaTable.isDeltaTable(spark, path)) {
        println(s"ℹ️ Creating empty Delta table at: $path")
        schemaDF.limit(0).write.format("delta").mode(SaveMode.Overwrite).save(path)
      }
    }

    // --- Define paths ---
    val manifestPath = s"$s3Base/output/doc_manifest"
    val chunksPath = s"$s3Base/output/rag/chunks"
    val embeddingPath = s"$s3Base/output/rag/embeddings"
    val retrievalIndexPath = s"$s3Base/output/rag/retrieval_index"

    // --- Initialize empty Delta tables if missing ---
    val emptyDocsDF = Seq(("","", "")).toDF("docId", "contentHash", "uri").limit(0)
    val emptyChunksDF = Seq(ChunkRow("", "", 0, "", "")).toDF()
    val emptyEmbeddingsDF = Seq(EmbeddedChunk("", "", 0, "", "", Array.emptyFloatArray)).toDF()
    val emptyRetrievalDF = Seq(("", "", 0, "", Array.emptyFloatArray, "", "", java.sql.Timestamp.valueOf("1970-01-01 00:00:00"))).toDF(
      "docId", "chunkId", "chunkIx", "chunkText", "embedding", "uri", "modelVer", "version_ts"
    )

    ensureDeltaTable(manifestPath, emptyDocsDF)
    ensureDeltaTable(chunksPath, emptyChunksDF)
    ensureDeltaTable(embeddingPath, emptyEmbeddingsDF)
    ensureDeltaTable(retrievalIndexPath, emptyRetrievalDF)

    // --- Core UDFs ---
    val extractTextUDF = udf((b: Array[Byte]) => PdfUtils.extractText(b))
    val sha256 = udf((input: String) => {
      val md = MessageDigest.getInstance("SHA-256")
      md.digest(input.getBytes("UTF-8")).map("%02x".format(_)).mkString
    })
    val chunkUDF = udf((s: String) => Chunker.split(s))

    // --- STEP 1 & 2: Ingest PDFs ---
    val raw = spark.read
      .format("binaryFile")
      .option("recursiveFileLookup", "true")
      .option("pathGlobFilter", "*.pdf")
      .load(s"$s3Base/pdfs")

    val docs = raw.select(
        $"path".as("uri"),
        extractTextUDF($"content").as("text")
      )
      .withColumn("docId", sha256($"uri"))
      .withColumn("contentHash", sha256($"text"))

    val currentDocs = docs.select("docId", "contentHash", "uri")
    val totalDocs = docs.count()

    // --- STEP 3: Delta comparison ---
    val existingManifest = try {
      spark.read.format("delta").load(manifestPath)
    } catch {
      case _: Exception => spark.emptyDataFrame
    }

    val freshDocs = if (existingManifest.isEmpty) {
      docs
    } else {
      docs.as("new")
        .join(existingManifest.as("old"), Seq("docId", "contentHash"), "left_anti")
    }

    val newDocsCount = freshDocs.count()
    if (newDocsCount == 0) {
      println("\n✅ No new or changed PDFs to process.")
      spark.stop()
      return
    }

    val changedUris = freshDocs.select("uri").as[String].collect().mkString("\n- ", "\n- ", "")

    // --- STEP 4: Chunking ---
    val tChunkStart = Instant.now()
    val exploded = freshDocs.withColumn("chunk", explode(chunkUDF($"text"))).drop("text")

    val chunked = exploded.withColumn(
        "chunkIx",
        row_number().over(Window.partitionBy("docId").orderBy("chunk"))
      ).withColumn("chunkIx", col("chunkIx").cast(IntegerType))
      .withColumn("chunkId", chunkHash($"docId", $"chunk"))
      .select("docId", "contentHash", "chunkIx", "chunkId", "chunk")

    val tChunkEnd = Instant.now()
    val totalChunksInRun = chunked.count()

    // --- STEP 5: Embeddings ---
    val existingEmbeddings = try {
      spark.read.format("delta").load(embeddingPath)
    } catch {
      case _: Exception => spark.emptyDataFrame
    }

    val totalChunksToConsider = chunked.count()
    val freshChunks = if (existingEmbeddings.isEmpty) chunked else {
      val currentModelEmbeddings = existingEmbeddings
        .filter(col("modelVer") === modelVersion)
        .select("chunkId")
      chunked.as("new")
        .join(currentModelEmbeddings.as("old"), Seq("chunkId"), "left_anti")
    }

    val newChunkCount = freshChunks.count()
    val skippedChunks = totalChunksToConsider - newChunkCount

    val tEmbedStart = Instant.now()
    var embeddedDF: DataFrame = spark.emptyDataset[EmbeddedChunk].toDF()

    if (newChunkCount > 0) {
      val embedded = freshChunks.as[ChunkRow].mapPartitions { partition =>
        val rows = partition.toVector
        val texts = rows.map(_.chunk)
        val embeddings = OllamaClient.generateEmbeddingsBatch(texts)
        rows.zip(embeddings).iterator.collect {
          case (row, Some(embedding)) =>
            EmbeddedChunk(row.docId, row.contentHash, row.chunkIx, row.chunkId, row.chunk, embedding, modelVersion)
        }
      }(Encoders.product[EmbeddedChunk])
      embeddedDF = embedded.toDF()
    }
    val tEmbedEnd = Instant.now()

    // --- STEP 6: Upserts ---
    if (totalChunksInRun > 0) {
      if (!DeltaTable.isDeltaTable(spark, chunksPath)) {
        chunked.write.format("delta").mode("overwrite").save(chunksPath)
      } else {
        val chunksTable = DeltaTable.forPath(spark, chunksPath)
        chunksTable.as("target")
          .merge(chunked.as("source"), "target.chunkId = source.chunkId")
          .whenMatched().updateAll()
          .whenNotMatched().insertAll()
          .execute()
      }
    }

    if (embeddedDF.count() > 0) {
      val mergeCondition = s"target.chunkId = source.chunkId AND target.modelVer = '$modelVersion'"
      if (!DeltaTable.isDeltaTable(spark, embeddingPath)) {
        embeddedDF.write.format("delta").mode("overwrite").save(embeddingPath)
      } else {
        val embeddingsTable = DeltaTable.forPath(spark, embeddingPath)
        embeddingsTable.as("target")
          .merge(embeddedDF.as("source"), mergeCondition)
          .whenMatched().updateAll()
          .whenNotMatched().insertAll()
          .execute()
      }
    }

    currentDocs.write.format("delta").mode("overwrite").save(manifestPath)

    // --- STEP 7: Retrieval Index ---
    val allChunks = spark.read.format("delta").load(chunksPath)
    val allEmbeddings = spark.read.format("delta").load(embeddingPath)

    val retrievalIndex = allEmbeddings.as("e")
      .join(allChunks.as("c"),
        col("e.docId") === col("c.docId") && col("e.chunkId") === col("c.chunkId"),
        "inner"
      )
      .join(currentDocs.as("d"),
        col("c.docId") === col("d.docId") && col("c.contentHash") === col("d.contentHash"),
        "inner"
      )
      .filter(col("e.modelVer") === modelVersion)
      .select(
        $"e.docId", $"e.chunkId", $"c.chunkIx", $"c.chunk".as("chunkText"),
        $"e.embedding", $"d.uri", $"e.modelVer", current_timestamp().as("version_ts")
      )

    retrievalIndex.write.format("delta").mode("overwrite").save(retrievalIndexPath)

    // --- STEP 8: Summary ---
    val summary =
      s"""
         |Pipeline Summary:
         |--------------------------
         |Total Documents: $totalDocs
         |New/Changed PDFs: $newDocsCount
         |Changed URIs: ${if (newDocsCount > 0) changedUris else "None"}
         |Total Chunks: $totalChunksToConsider
         |New Chunks Embedded: $newChunkCount
         |Skipped (Already Embedded): $skippedChunks
         |Chunking Time (ms): ${Duration.between(tChunkStart, tChunkEnd).toMillis}
         |Embedding Time (ms): ${Duration.between(tEmbedStart, tEmbedEnd).toMillis}
         |Total Execution Time (ms): ${Duration.between(start, Instant.now()).toMillis}
         |Model Version: $modelVersion
         |Timestamp: ${Instant.now()}
       """.stripMargin

    println(summary)
    Seq(summary).toDF("summary").coalesce(1).write.mode("overwrite").text(s"$s3Base/output/run_summary.txt")

    spark.stop()
  }
}
