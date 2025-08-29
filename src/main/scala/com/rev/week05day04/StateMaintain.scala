package com.rev.week05day04

import org.apache.spark.sql.SparkSession

object StateMaintain {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("Example for state maintenance").master("local[*]").getOrCreate()

    import spark.implicits._
    val lines = spark.readStream.format("socket").option("host", "localhost").option("port", 9999).load()
    spark.sparkContext.setLogLevel("ERROR")

    val words = lines.as[String].flatMap(_.split(" "))

    val wordCount = words.groupBy("value").count()

    val query = wordCount.writeStream
      .outputMode("complete").format("console").start()

    query.awaitTermination()
  }

}
