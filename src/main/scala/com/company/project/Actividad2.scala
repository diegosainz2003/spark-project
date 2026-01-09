package com.company.project

import org.apache.spark.sql.{SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.log4j.Logger

object Actividad2 {

  val logger: Logger = Logger.getLogger(this.getClass)

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Limpieza Conciertos")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._

    try {

      logger.info("Leyendo archivo conciertos.csv")

      // =========================
      // LECTURA
      // =========================
      val df = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("data/conciertos.csv")

      // =========================
      // FASE 1: LIMPIEZA BASE
      // =========================
      val dfBase = df
        .withColumn(
          "Artist",
          regexp_replace(col("Artist"), "[^a-zA-Z0-9 ]", "")
        )
        .withColumn(
          "Tour title",
          regexp_replace(col("Tour title"), "[^a-zA-Z0-9 ]", "")
        )
        // Year(s) → Year
        .withColumn(
          "Year",
          split(col("Year(s)"), "-")(0)
        )
        .drop("Year(s)")
        // Eliminar Peak
        .drop("Peak")
        // All Time Peak sin corchetes
        .withColumn(
          "All Time Peak",
          regexp_replace(col("All Time Peak"), "[\\[\\]]", "")
        )


        // Renombrar columna
        val dfRenombrado = dfBase
	.withColumnRenamed(
          "Adjustedgross (in 2022 dollars)",
          "Adjusted gross"
        )

      logger.info("Limpieza base completada")

      // =========================
      // FASE 2: LIMPIEZA MONETARIA
      // =========================

 val dfMonetario = dfRenombrado
        .withColumn(
          "Actual gross_clean",
          regexp_replace(col("Actualgross"), "[$,]", "").cast("long")
        )
        .withColumn(
          "Adjusted gross_clean",
          regexp_replace(col("Adjusted gross"), "[$,]", "").cast("long")
        )


      logger.info("Columnas monetarias limpiadas")

      // =========================
      // FASE 3: COLUMNAS DERIVADAS
      // =========================
      val dfLimpio = dfMonetario
        .withColumn(
          "Diff gross",
          col("Adjusted gross_clean") - col("Actual gross_clean")
        )

      // =========================
      // FASE 4: TOTAL POR ARTISTA
      // =========================
      val windowArtist = Window.partitionBy("Artist")

      val dfFinal = dfLimpio
        .withColumn(
          "Total actual gross",
          sum("Actual gross_clean").over(windowArtist)
        )

      // =========================
      // RESULTADOS
      // =========================
      logger.info("Ordenado por Rank ascendente")
      dfFinal.orderBy(col("Rank").asc).show(false)

      logger.info("Ordenado por Total actual gross descendente")
      dfFinal.orderBy(col("Total actual gross").desc).show(false)

      // =========================
      // GUARDADO
      // =========================
      dfFinal.write
        .mode("overwrite")
        .option("header", "true")
        .csv("output/conciertos_csv")

      dfFinal.write
        .mode("overwrite")
        .parquet("output/conciertos_parquet")

      logger.info("Datos guardados correctamente en CSV y Parquet")

    } catch {
      case e: Exception =>
        logger.error("Error durante la limpieza de datos", e)
    } finally {
      spark.stop()
    }
  }
}
