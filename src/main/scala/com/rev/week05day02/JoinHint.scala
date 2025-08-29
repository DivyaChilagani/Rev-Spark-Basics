package com.rev.week05day02

import org.apache.spark.sql.SparkSession

object JoinHint extends App {

  val spark = SparkSession.builder().appName("Broadcast join example").master("local[*]").getOrCreate()

  spark.sparkContext.setLogLevel("WARN")

  import spark.implicits._

  val smallDF = Seq(
    (1, "Alice"),
    (2, "Bob"),
    (3, "Charlie")
  ).toDF("id", "name")

  smallDF.write.mode("overwrite").json("small.json")

  val largeDf = Seq (
    (1, "Electronics"),
    (2, "Clothing"),
    (3, "Books"),
    (4, "Toys")
  ).toDF("id", "category")

  largeDf.write.mode("overwrite").parquet("large.parquet")

  val small = spark.read.json("small.json")
  val large = spark.read.parquet("large.parquet")

  val joinedDf = small
    .hint("broadcast")
    .join(large, "id")

  joinedDf.show()

  spark.stop()

}
