package com.company.project

import org.apache.spark.sql.SparkSession
import org.apache.log4j.Logger

object ActividadSQL {

  val logger: Logger = Logger.getLogger(this.getClass)

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Limpieza Conciertos - Spark SQL")
      .master("local[*]")
      .getOrCreate()

    try {
      logger.info("Leyendo archivo conciertos.csv")

      // ============================
      // 1. LECTURA DEL CSV
      // ============================
      val dfRaw = spark.read
        .option("header", "true")
        .option("inferSchema", "false") // MUY IMPORTANTE
        .csv("data/conciertos.csv")

      dfRaw.createOrReplaceTempView("concerts_raw")

      logger.info("Vista SQL creada")

      // ============================
      // 2. LIMPIEZA + TRANSFORMACIÓN (SQL)
      // ============================
      val dfFinal = spark.sql("""
        SELECT
          Rank,

          -- Quitar corchetes de All Time Peak
          regexp_replace(`All Time Peak`, '\\\\[|\\\\]', '') AS all_time_peak,

          -- Limpiar texto
          regexp_replace(Artist, '[^a-zA-Z0-9 ]', '') AS artist,
          regexp_replace(`Tour title`, '[^a-zA-Z0-9 ]', '') AS tour_title,

          -- Año inicial
          split(`Year(s)`, '-')[0] AS year,

          Shows,

          -- Limpiar valores monetarios
          CAST(regexp_replace(`Actual gross`, '[^0-9]', '') AS BIGINT) AS actual_gross,
          CAST(regexp_replace(`Adjusted gross (in 2022 dollars)`, '[^0-9]', '') AS BIGINT) AS adjusted_gross

        FROM concerts_raw
      """)

      dfFinal.createOrReplaceTempView("concerts_clean")

      logger.info("Limpieza base completada")

      // ============================
      // 3. COLUMNAS DERIVADAS
      // ============================
      val dfEnriquecido = spark.sql("""
        SELECT
          *,
          adjusted_gross - actual_gross AS diff_gross,
          SUM(actual_gross) OVER (PARTITION BY artist) AS total_actual_gross
        FROM concerts_clean
      """)

      // ============================
      // 4. RESULTADOS
      // ============================
      logger.info("Ordenado por Rank ascendente")
      dfEnriquecido.orderBy("Rank").show(false)

      logger.info("Ordenado por Total actual gross descendente")
      dfEnriquecido.orderBy(org.apache.spark.sql.functions.col("total_actual_gross").desc).show(false)

      // ============================
      // 5. GUARDADO (opcional)
      // ============================
      dfEnriquecido.write
        .mode("overwrite")
        .option("header", "true")
        .csv("output/conciertos_limpio_csv")

      dfEnriquecido.write
        .mode("overwrite")
        .parquet("output/conciertos_limpio_parquet")

      logger.info("Archivos guardados correctamente")

    } catch {
      case e: Exception =>
        logger.error("Error durante la limpieza de datos", e)
    } finally {
      spark.stop()
    }
  }
}
