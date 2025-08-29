package com.rev.week05day03

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.window

object Sliding {
  def main (args: Array[String]): Unit = {
    val spark2 = SparkSession.builder().appName("Spark Streaming example").master("local[*]").getOrCreate()

    import spark2.implicits._

    val df = spark2.readStream
      .format("socket")
      .option("host", "localhost")
      .option("port", 9999)
      .load()
      .as[String]
      .map (value => {
        val parts = value.split(",")
        (java.sql.Timestamp.valueOf(parts(0)), parts(1).toInt)
      }).toDF("timestamp", "value")

//    spark2.sparkContext.setLogLevel("ERROR")

    val slidingAggDF = df.groupBy(window($"timestamp", "10 minutes", "5 minutes")).count()

    slidingAggDF.writeStream
      .outputMode("complete")
      .format("console")
      .start()
      .awaitTermination()
  }

}
