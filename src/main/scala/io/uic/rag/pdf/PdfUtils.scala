package io.uic.rag.pdf
import org.apache.pdfbox.pdmodel.PDDocument
import org.apache.pdfbox.text.PDFTextStripper
import java.io.ByteArrayInputStream

object PdfUtils {
  def extractText(bytes: Array[Byte]): String = {
    val doc = PDDocument.load(new ByteArrayInputStream(bytes))
    try new PDFTextStripper().getText(doc) finally doc.close()
  }
}
