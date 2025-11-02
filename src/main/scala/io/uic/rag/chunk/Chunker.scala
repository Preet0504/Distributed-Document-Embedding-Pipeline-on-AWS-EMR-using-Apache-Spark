package io.uic.rag.chunk

object Chunker {
  def normalize(s: String): String = s.replaceAll("\\s+", " ").trim

  def split(text: String, window: Int = 1800, overlap: Int = 250): Vector[String] = {
    val clean = normalize(text)
    val sentences = clean.split("(?<=[.!?])\\s+").toVector // split on sentence boundaries
    val chunks = Vector.newBuilder[String]

    var buffer = new StringBuilder()
    var i = 0

    while (i < sentences.length) {
      val sentence = sentences(i)
      if (buffer.length + sentence.length <= window) {
        buffer.append(sentence).append(" ")
        i += 1
      } else {
        chunks += buffer.toString().trim
        // Rewind overlap
        val rewind = overlap / 100 // reuse approx X sentences
        i = (i - rewind).max(0)
        buffer = new StringBuilder()
      }
    }

    if (buffer.nonEmpty) chunks += buffer.toString().trim
    chunks.result().filter(_.length >= 250) // clean garbage
  }
}
