package io.uic.rag.chunk

import io.uic.rag.pdf.PdfUtils
import org.scalatest.funsuite.AnyFunSuite
import java.nio.file.{Paths, Files}
import java.io.ByteArrayInputStream

class ChunkerTest extends AnyFunSuite {

  test("Chunker splits real PDF text correctly") {
    val pdfPath = Paths.get("src/test/resources/pdf/test1.pdf")
    val bytes   = Files.readAllBytes(pdfPath)
    val text    = PdfUtils.extractText(bytes)
    val chunks  = Chunker.split(text, window = 1800, overlap = 250)

    assert(chunks.nonEmpty, "Chunks should not be empty")
    assert(chunks.length > 1, "Should produce multiple chunks")
    assert(chunks.forall(_.length >= 250), "All chunks should be reasonably sized")

    println("Chunks:")
    chunks.foreach(c => println(s"---\n$c\n"))
  }
}
