package com.rev.week05day04

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.{GroupState, GroupStateTimeout}

object StateManagement {
  def main(ars: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("Example for State management").master("local[*]").getOrCreate()

    import spark.implicits._
    val input = spark.readStream
      .format("socket")
      .option("host", "localhost")
      .option("port", 9999)
      .load().as[String]
      .map( line => {
        val parts = line.split(" ")

        (parts(0), parts(1).toInt)
      }).toDF("key", "value")

    def updateState(key: String, values: Iterator[Int], state: GroupState[Int]): (String, Int) = {
      val sum = values.sum + state.getOption.getOrElse(0)
      state.update(sum)
      (key, sum)
    }

//    val stateful = input.as[(String, Int)]
//      .groupByKey(_._1)
//      .mapGroupsWithState(GroupStateTimeout.NoTimeout())(updateState)


//    val query = stateful.writeStream
//      .outputMode("update").format("console").start()
//
//    query.awaitTermination()
  }

}
