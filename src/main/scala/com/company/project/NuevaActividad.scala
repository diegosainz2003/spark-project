package com.company.project

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object NuevaActividad {
  def main(args: Array[String]): Unit = {

    println("--------------- Comienzo de Ejecución ----------------")

    val spark = SparkSession.builder()
      .appName("NuevaActividad - Conciertos")
      .master("local[*]")
      .getOrCreate()

    try {

      // =====================================================
      // PASO 1: LECTURA CSV Y LIMPIEZA DE CABECERAS
      // =====================================================
      val dfInicial = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .option("quote", "\"")
        .option("escape", "\"")
        .csv("data/conciertos.csv")

      val nombresCorrectos = Seq(
        "Rank",
        "Peak",
        "All Time Peak",
        "Actual gross",
        "Adjusted gross (in 2022 dollars)",
        "Artist",
        "Tour title",
        "Year(s)",
        "Shows",
        "Average gross",
        "Ref"
      )

      val dfLimpio = dfInicial.toDF(nombresCorrectos: _*)

      // =====================================================
      // PASO 2: TRANSFORMACIONES DE TEXTO Y FECHAS
      // =====================================================
      val dfConFechas = dfLimpio
        .withColumn(
          "Year",
          regexp_extract(col("Year(s)"), "(\\d{4})", 1)
        )
        .withColumn(
          "All Time Peak",
          regexp_extract(col("All Time Peak"), "(\\d+)", 1)
        )
        .drop("Peak", "Year(s)")

      // =====================================================
      // PASO 3: TRANSFORMACIONES ECONÓMICAS
      // =====================================================
      val dfEconomico = dfConFechas
        .withColumn(
          "Actual_gross_Num",
          regexp_replace(col("Actual gross"), "[^0-9]", "").cast("double")
        )
        .withColumn(
          "Adjusted_gross_Num",
          regexp_replace(
            col("Adjusted gross (in 2022 dollars)"),
            "[^0-9]",
            ""
          ).cast("double")
        )
        .withColumnRenamed(
          "Adjusted gross (in 2022 dollars)",
          "Adjusted gross"
        )

      // =====================================================
      // PASO 4: COLUMNAS DERIVADAS
      // =====================================================
      val wArtist = Window.partitionBy("Artist")

      val dfFinal = dfEconomico
        .withColumn(
          "Diff gross",
          col("Adjusted_gross_Num") - col("Actual_gross_Num")
        )
        .withColumn(
          "Total actual gross",
          sum(col("Actual_gross_Num")).over(wArtist)
        )

      // =====================================================
      // PASO 5: CONSULTAS FINALES
      // =====================================================
        println("---- Ordenado por Rank Ascendente ----")
      dfFinal.orderBy(col("Rank").asc).show(10)

      println("---- Ordenado por Total Actual Gross Descendente ----")
      dfFinal.orderBy(col("Total actual gross").desc).show(10)

      println("--------------- Final de Ejecución ----------------")

    } finally {
      spark.stop()
    }
  }
}
