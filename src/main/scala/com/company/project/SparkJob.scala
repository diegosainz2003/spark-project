package com.company.project

import org.apache.spark.sql.SparkSession

object SparkJob {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Spark Local Job")
      .master("local[*]")
      .getOrCreate()

    println("SparkSession creada correctamente")

    spark.stop()
  }
}
