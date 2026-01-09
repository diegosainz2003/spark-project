package com.company.project

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object ActividadNueva {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Limpieza Conciertos - DataFrame API")
      .master("local[*]")
      .getOrCreate()

    try {

      // =====================================================
      // 1. LECTURA DEL CSV
      // =====================================================
      val dfRaw = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("data/conciertos.csv")

      // =====================================================
      // 2. LIMPIEZA DE TEXTO, AÑOS Y COLUMNAS
      // =====================================================
      val dfBase = dfRaw
        // Eliminar signos, símbolos y acentos (dejamos solo letras, números y espacios)
        .withColumn("Artist", regexp_replace(col("Artist"), "[^a-zA-Z0-9 ]", ""))
        .withColumn("Tour title", regexp_replace(col("Tour title"), "[^a-zA-Z0-9 ]", ""))

        // Extraer solo el número de All Time Peak
        .withColumn("All Time Peak", regexp_extract(col("All Time Peak"), "(\\d+)", 1))

        // Extraer año inicial y renombrar a Year
        .withColumn("Year", regexp_extract(col("Year(s)"), "(\\d{4})", 1))
        .drop("Year(s)")
        .drop("Peak")

      // =====================================================
      // 3. LIMPIEZA MONETARIA Y RENOMBRADO
      // =====================================================
      val dfMonetario = dfBase
        .withColumn(
          "Actual gross",
          regexp_replace(col("Actualgross"), "[^0-9]", "").cast("double")
        )
        .withColumn(
          "Adjusted gross",
          regexp_replace(
            col("Adjustedgross (in 2022 dollars)"),
            "[^0-9]",
            ""
          ).cast("double")
        )
        .drop("Adjustedgross (in 2022 dollars)")

      // =====================================================
      // 4. COLUMNAS DERIVADAS
      // =====================================================
      val dfDerivado = dfMonetario
        .withColumn(
          "Diff gross",
          col("Adjusted gross") - col("Actual gross")
        )

      // =====================================================
      // 5. TOTAL ACTUAL GROSS POR ARTISTA
      // =====================================================
      val wArtist = Window.partitionBy("Artist")

      val dfFinal = dfDerivado
        .withColumn(
          "Total actual gross",
          sum(col("Actual gross")).over(wArtist)
        )

      // =====================================================
      // 6. RESULTADOS SOLICITADOS
      // =====================================================

      println("=== Ordenado por Rank ascendente ===")
      dfFinal.orderBy(col("Rank").asc).show(10, truncate = false)

      println("=== Ordenado por Total actual gross descendente ===")
      dfFinal.orderBy(col("Total actual gross").desc).show(10, truncate = false)

    } finally {
      spark.stop()
    }
  }
}
