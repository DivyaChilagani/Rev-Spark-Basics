package com.rev.week05day02

import com.rev.week05day02.JoinHint.spark
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object AQE extends App {
  val spark = SparkSession.builder().appName("AQEExample").master("local[*]")
    .config("spark.sql.adaptive.enabled", "true").getOrCreate()
  spark.sparkContext.setLogLevel("ERROR")


  val df = spark.read
    .option("header", "true")
    .option("infrastructure", "true")
    .csv("users.csv")

  df.groupBy("user_id").agg(sum("amount").alias("sum_id")).show()

  spark.stop()

}
