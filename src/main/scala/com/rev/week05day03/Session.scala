package com.rev.week05day03

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.window

object Session {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("Session window example").master("local[*]").getOrCreate()

    import spark.implicits._
    val df = spark.readStream
      .format("socket")
      .option("host", "localhost")
      .option("port", 9999)
      .load()
      .as[String]
      .map(value => {
        val parts = value.split(",")
        (java.sql.Timestamp.valueOf(parts(0)), parts(1).toInt)
      }).toDF("timestamp", "value")

    spark.sparkContext.setLogLevel("ERROR")

    val aggDF = df.groupBy(window($"timestamp", "30 minutes")).count()

    aggDF.writeStream
      .outputMode("complete")
      .format("console")
      .start()
      .awaitTermination()
  }

}
