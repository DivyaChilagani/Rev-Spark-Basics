//package com.rev.week05day01
//
//import org.apache.spark.sql.SparkSession
//
//object cvsexamp {
//  def main(args: Array[String]) {
//    val spark = SparkSession.builder().appName("Read Csv Example").master("local[*]").getOrCreate()
//
//    val sc = spark.sparkContext()
//    val csv = sc.textFile("users.csv")
//
//    val count = csv.read.count()
//
//    println(count)
//    spark.stop()
//
//  }
//
//}
