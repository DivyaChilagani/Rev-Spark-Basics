package com.rev.week05day02

import org.apache.spark.sql.SparkSession

object SparkPrint extends App {

  val spark1 = SparkSession.builder().appName("ElectronicsSalesPartition example")
    .master("local[*]").getOrCreate()

  spark1.sparkContext.setLogLevel("WARN")

  println("Hello World!!!")

}
