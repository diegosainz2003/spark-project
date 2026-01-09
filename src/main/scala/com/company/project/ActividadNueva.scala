package com.company.project

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object ActividadNueva {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Limpieza Conciertos - DataFrame API")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._

    try {

      // =====================================================
      // 1. LECTURA DEL CSV
      // =====================================================
      val dfRaw = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("data/conciertos.csv")

      dfRaw.printSchema()

      // =====================================================
      // 2. LIMPIEZA BASE (texto y años)
      // =====================================================
      val dfBase = dfRaw
        .withColumn(
          "Artist",
          regexp_replace(col("Artist"), "[^a-zA-Z0-9 ]", "")
        )
        .withColumn(
          "Tour title",
          regexp_replace(col("Tour title"), "[^a-zA-Z0-9 ]", "")
        )
        .withColumn(
          "All Time Peak",
          regexp_replace(col("All Time Peak"), "\\[|\\]", "")
        )
        .withColumn(
          "Year",
          split(col("Year(s)"), "-")(0)
        )
        .drop("Year(s)")
        .drop("Peak")

      // =====================================================
      // 3. LIMPIEZA MONETARIA (AQUÍ ESTABA EL PROBLEMA)
      // =====================================================
      val dfMonetario = dfBase
        .withColumn(
          "Actual_gross_clean",
          expr("try_cast(regexp_replace(`Actualgross`, '[^0-9]', '') AS BIGINT)")
        )
        .withColumn(
          "Adjusted_gross_clean",
          expr("try_cast(regexp_replace(`Adjustedgross (in 2022 dollars)`, '[^0-9]', '') AS BIGINT)")
        )
        .withColumn(
          "Average_gross_clean",
          expr("try_cast(regexp_replace(`Average gross`, '[^0-9]', '') AS BIGINT)")
        )

      // =====================================================
      // 4. COLUMNAS DERIVADAS
      // =====================================================
      val dfFinal = dfMonetario
        .withColumn(
          "Diff_gross",
          col("Adjusted_gross_clean") - col("Actual_gross_clean")
        )

      // =====================================================
      // 5. EJEMPLO: AGREGACIÓN POR ARTISTA
      // =====================================================
      val wArtist = Window.partitionBy("Artist")

      val dfAgg = dfFinal
        .withColumn(
          "Total_actual_gross_by_artist",
          sum("Actual_gross_clean").over(wArtist)
        )

      // =====================================================
      // 6. RESULTADOS
      // =====================================================
      dfAgg.show(truncate = false)
      dfAgg.printSchema()

    } catch {
      case e: Exception =>
        e.printStackTrace()
    } finally {
      spark.stop()
    }
  }
}
