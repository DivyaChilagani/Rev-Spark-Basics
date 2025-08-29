package com.rev.week05day04

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.expr

object JoinInStreams {
  def main (args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("Example for Join in Streams").master("local[*]").getOrCreate()

    import spark.implicits._

    val stream1 = spark.readStream
      .format("socket")
      .option("host", "localhost")
      .option("port", 9999)
      .load()
      .selectExpr("value")
      .as[String]
      .map (line => {
        val parts = line.split(" ")
        (parts(0), java.sql.Timestamp.valueOf(parts(1)), parts(2))
      }).toDF("id", "eventTime", "value1")
      .withWatermark("eventTime", "10 minutes")

    val stream2 = spark.readStream
      .format("socket")
      .option("host", "localhost")
      .option("port", 8888)
      .load()
      .selectExpr("value")
      .as[String]
      .map (line => {
        val parts = line.split(" ")
        (parts(0), java.sql.Timestamp.valueOf(parts(1)), parts(2))
      }).toDF("id", "eventTime", "value2")
      .withWatermark("eventTime", "10 minutes")

    spark.sparkContext.setLogLevel("ERROR")

    val joined = stream1.join(
      stream2,
      expr(
        """
            stream1.id = stream2.id AND
            stream1.eventTime BETWEEN stream2.eventTime - INTERVAL 5 MINUTES AND stream2.eventTime + INTERVAL 5 MINUTES
        """)
    )

    val query = joined.writeStream.outputMode("append").format("console").start()

    query.awaitTermination()
  }

}
