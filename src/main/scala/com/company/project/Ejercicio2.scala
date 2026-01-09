package com.company.project 

import org.apache.spark.sql.SparkSession
import org.apache.log4j.Logger
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window


object Ejercicio2 {

val logger: Logger = Logger.getLogger(this.getClass)

def main (args: Array[String]): Unit = {

val spark = SparkSession.builder()
		.appName("Limpieza Conciertos")
		.master("local[*]")
		.getOrCreate()


import spark.implicits._

try {
	logger.info("Leyendo archivo conciertos.csv")
	
	val df = spark.read 
		.option("header", "true")
		.option("inferSchema", "true")
		.csv("data/conciertos.csv")


	val dfLimpio = df
		.withColumn("Artist",
			regexp_replace(col("Artist"), "[^a-zA-Z0-9]", "")
		)
		.withColumn("Tour title", 
			regexp_replace(col("Tour title"), "[^a-zA-Z0-9]", "")
		)

		.withColumn("Year", split(col("Year(s)"), "-")(0))
		.drop("Year(s)")


		.drop("Peak")


		.withColumn(
			"All Time Peak",
			 regexp_replace(col("All Time Peak"), "[\\[\\]]", "")
		)

		.withColumnRenamed(
			"Adjusted gross (in 2022 dollars)", 
			"Adjusted gross"
		)
		.withColumn(
			"Actual gross",
			regexp_replace(col("Actual gross"), "[$,]", "").cast("long")
		)
		
		.withColumn(
			"Adjusted gross",
			regexp_replace(col("Adjusted gross"), "[$,]", "").cast("long")
		)

		.withColumn(
			"Diff gross",
			col("Adjusted gross") - col ("Actual gross")
		)

	val groosArtista = Window.partitionBy("Artist")

	val dfFinal = dfLimpio 
		.withColumn( "Total actual gross", sum("Actual gross").over(groosArtista)
		)

logger.info("Ordenado por Rank ascendente")
dfFinal.orderBy(col("Rank").asc).show(false)

logger.info("Ordenado por total actual gross descendente")
dfFinal.orderBy(col("Total actual gross").desc).show(false)


    } catch {
      case e: Exception =>
        logger.error("Error durante la limpieza de datos", e)
    } finally {
      spark.stop()
    }
  }
}

