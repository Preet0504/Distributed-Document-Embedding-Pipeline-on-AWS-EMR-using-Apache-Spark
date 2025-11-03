package io.uic.rag

import org.scalatest.funsuite.AnyFunSuite
import org.apache.spark.sql.SparkSession
import io.uic.rag.chunk.Chunker
import io.uic.rag.pdf.PdfUtils

import java.nio.file.{Files, Paths}

class PipelineIntegrationTest extends AnyFunSuite {

  val spark = SparkSession.builder()
    .appName("PipelineIntegrationTest")
    .master("local[*]")
    .getOrCreate()

  import spark.implicits._

  test("Full pipeline should produce embeddings DataFrame schema") {
    val pdfPath = Paths.get("src/test/resources/pdf/test1.pdf")
    val bytes   = Files.readAllBytes(pdfPath)
    val text    = PdfUtils.extractText(bytes)
    val chunks  = Chunker.split(text, window = 1800, overlap = 250)
    assert(chunks.nonEmpty, "Chunker should produce at least one chunk")

    // Simulated embeddings
    val embeddings = chunks.zipWithIndex.map { case (text, idx) =>
      (s"doc1", idx, text, Seq.fill(5)(scala.util.Random.nextFloat())) // fake vector of 5 dims
    }

    val df = embeddings.toDF("doc_id", "chunk_id", "text", "embedding")
    assert(df.columns.contains("embedding"), "Output should have embedding column")
    assert(df.count() == chunks.size, "All chunks should be present in DataFrame")
  }

}
