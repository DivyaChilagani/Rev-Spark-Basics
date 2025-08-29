package com.rev.week05day02

import org.apache.spark.sql.SparkSession

object Pruning extends App {

  val spark1 = SparkSession.builder().appName("ElectronicsSalesPartition example")
    .master("local[*]").getOrCreate()

  spark1.sparkContext.setLogLevel("WARN")

  import spark1.implicits._

  val salesDF = Seq(
    (1, 101, "2025-08-10", 250.0),
    (2, 102, "2025-08-10", 2500.0),
    (3, 103, "2025-08-10", 150.0),
    (4, 101, "2025-08-10", 3000.0)
  ).toDF("sales_ id", "product_id", "date", "amount")

  val productDF = Seq(
    (101, "Mobile", "Electronics"),
    (102, "Laptop", "Electronics"),
    (103, "Books", "Stationary")
  ).toDF("id", "name", "category")

  salesDF.write.mode("overwrite").csv("sales.csv")
  productDF.write.mode("overwrite").csv("products.csv")

  val sales = spark1.read.csv("sales.csv")
  val products = spark1.read.csv("products.csv")

  sales
    .join(products, sales("product_id") === products("id"))
    .where(products("category") === "Electronics")
    .select(sales("*"))
    .write
    .mode("overwrite")
    .partitionBy("date")
    .parquet("output")

  println("Electronics sales have been saved to 'output' folder, partitioned by date")

  spark1.stop()

}
