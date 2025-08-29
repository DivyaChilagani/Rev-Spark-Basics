package com.rev.week05day04

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.window

object DeduplicateAgg {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("Example for State management").master("local[*]").getOrCreate()

    import spark.implicits._

    val input = spark.readStream.format("socket")
      .option("host", "localhost")
      .option("port", 9999)
      .load()
      .as[String]
      .map (line => {
        val parts = line.split(" ")
        (parts(0), java.sql.Timestamp.valueOf(parts(1)), parts(2))
      }).toDF("id", "eventTime", "value")

    val deduplicatedStream = input.withWatermark("eventTime", "10 minutes")
      .dropDuplicates("id", "eventTime")

    val aggregatedStream = deduplicatedStream
      .groupBy(window($"eventTime", "10 minutes"), $"id")
      .count()

    val query = aggregatedStream.writeStream.outputMode("update").format("console").start()

    query.awaitTermination()
  }

}
