package com.rev.week05day03

import org.apache.spark.sql.SparkSession

object MicroProcessing {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("Micro Batching").master("local[*]").getOrCreate()


  }

}
