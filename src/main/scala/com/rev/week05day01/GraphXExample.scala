package com.rev.week05day01

import org.apache.spark.graphx.{Edge, _}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession

object GraphXExample {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("Social Network Analysis with GraphX").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    val sc = spark.sparkContext

    //step 1: create vertices
    val users: RDD[(VertexId, (String, String))] = sc.parallelize(Seq(
      (1L, ("Alice", "Student")),
      (2L, ("Bob", "Doctor")),
      (3L, ("Charlie", "Engineer")),
      (4L, ("David", "Engineer")),
      (5L, ("Emma", "Teacher"))
    ))

    //step 2: create edges (relationships)
    val relationships: RDD[Edge[String]] = sc.parallelize(Seq(
      Edge(1L, 2L, "friend"),
      Edge(2L, 3L, "colleague"),
      Edge(3L, 4L, "friend"),
      Edge(4L, 5L, "neighbour"),
      Edge(5L, 1L, "friend"),
      Edge(2L, 5L, "friend")
    ))

    val graph = Graph(users, relationships)
    println("==== Graph Info====")
    println(s"Total vertices: ${graph.numVertices}")
    println(s"Total edges: ${graph.numEdges}")

    //step 4: PageRank (find influential people)
    val ranks = graph.pageRank(0.0001).vertices
    println("\n === PageRank (Influence Score) ===")
    users.join(ranks).collect.foreach {
      case (id, ((name, _), rank)) =>
        println(s"$name has influence score: $rank")
    }

   //step 5: Connected components (Find communities)
   val communities = graph.connectedComponents().vertices
    println("\n=== Connected Components (Communities) ===")
    users.join(communities).collect.foreach {
      case (id, ((name, _), communityId)) =>
        println(s"$name is in community $communityId")
    }

    //step 6: triangle counting (mutual friends)
    val triangleCounts = graph.triangleCount().vertices
    println("\n=== Triangle Count (Mutual friend) ===")
    users.join(triangleCounts).collect.foreach {
      case (id, ((name, _), count)) =>
        println(s"$name is part of $count triangles")
    }

    spark.stop()
  }
}
