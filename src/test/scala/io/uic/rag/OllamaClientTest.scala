package io.uic.rag.embed

import org.scalatest.funsuite.AnyFunSuite

class OllamaClientTest extends AnyFunSuite {

  test("Check Ollama server connection") {
    val isConnected = OllamaClient.checkConnection()
    assert(isConnected, "Failed to connect to Ollama server — is it running?")
  }

  test("Generate embedding for a single string") {
    val result = OllamaClient.generateEmbedding("The quick brown fox jumps over the lazy dog.")
    assert(result.isRight, s"Embedding generation failed: $result")

    val embedding = result.toOption.get
    assert(embedding.length > 0, "Embedding should not be empty")
    println(s"Single embedding dimension: ${embedding.length}")
  }

  test("Generate embeddings in batch") {
    val inputs = Seq(
      "Chunk 1: hello world.",
      "Chunk 2: Spark is fast.",
      "Chunk 3: Ollama embeddings test."
    )

    val result = OllamaClient.generateEmbeddingsBatch(inputs)

    assert(result.nonEmpty, "Batch result should not be empty")
    assert(result.forall(_.nonEmpty), "All embeddings should be successfully generated")

    val dims = result.map(_.get.length).distinct
    assert(dims.size == 1, s"Inconsistent embedding sizes: $dims")
    println(s"Batch embeddings dimension: ${dims.head}")
  }
}
