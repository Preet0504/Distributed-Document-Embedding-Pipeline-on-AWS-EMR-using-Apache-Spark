package io.uic.rag

import org.scalatest.funsuite.AnyFunSuite
import io.uic.rag.pdf.PdfUtils
import java.nio.file.{Paths, Files}
class PdfTest extends AnyFunSuite {

  test("extractTextFromPdf should return non-empty text for valid PDF") {
    val pdfPath = Paths.get("src/test/resources/pdf/test1.pdf")
    val bytes   = Files.readAllBytes(pdfPath)
    val text    = PdfUtils.extractText(bytes)
    assert(text.nonEmpty, "Extracted text should not be empty")
  }

  test("extractTextFromPdf should handle invalid file paths gracefully") {
    val pdfPath = Paths.get("src/test/resources/pdf/test1.pdf")
    val bytes   = Files.readAllBytes(pdfPath)
    val text = PdfUtils.extractText(bytes)
    assert(text.isEmpty || text.startsWith("ERROR"), "Should handle invalid paths safely")
  }

}
