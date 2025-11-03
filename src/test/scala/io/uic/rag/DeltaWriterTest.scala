package io.uic.rag

import org.scalatest.funsuite.AnyFunSuite
import org.apache.spark.sql.SparkSession
import io.delta.tables._

class DeltaWriterTest extends AnyFunSuite {

  val spark = SparkSession.builder()
    .appName("DeltaWriterTest")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()

  import spark.implicits._

  test("Delta table should be created and readable") {
    val data = Seq(("doc1", 0, "This is a test chunk")).toDF("doc_id", "chunk_id", "text")
    val path = "tmp/test-delta"

    data.write.format("delta").mode("overwrite").save(path)

    val deltaTable = DeltaTable.forPath(path)
    val df = deltaTable.toDF
    assert(df.count() == 1, "Delta table should have one row")

    // Clean up after test
    import org.apache.hadoop.fs.{FileSystem, Path}
    FileSystem.get(spark.sparkContext.hadoopConfiguration).delete(new Path(path), true)
  }

}
