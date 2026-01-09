package com.company.project

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.log4j.{Level, Logger}

object TransformacionesBasicas {

  def main(args: Array[String]): Unit = {

    // =========================
    // CONFIGURACIÓN DE LOGGING
    // =========================
    Logger.getLogger("org").setLevel(Level.WARN)
    val logger = Logger.getLogger(this.getClass)

    logger.info("Iniciando aplicación Spark")

    // =========================
    // SPARK SESSION
    // =========================
    val spark = SparkSession.builder()
      .appName("Transformaciones Básicas")
      .master("local[*]")
      .getOrCreate()

    try {
      // =========================
      // LECTURA DEL FICHERO
      // =========================
      logger.info("Leyendo fichero de texto")

      val df = spark.read
        .option("header", "false")
        .option("inferSchema", "true")
        .csv("data/datos_ejemplo.txt")
        .toDF("nombre", "edad", "salario")

      logger.info("Datos leídos correctamente")

      // =========================
      // TRANSFORMACIONES BÁSICAS
      // =========================

      // 1. Filtrar salario > 50000
      val dfFiltrado = df.filter(col("salario") > 50000)

      // 2. Seleccionar columnas
      val dfSeleccion = dfFiltrado.select("nombre", "salario")

      // 3. Mostrar por pantalla (acción)
      dfSeleccion.show()

      // =========================
      // ESCRITURA CSV
      // =========================
      dfSeleccion.write
        .mode("overwrite")
        .option("header", "true")
        .csv("output/csv")

      logger.info("Archivo CSV guardado")

      // =========================
      // ESCRITURA PARQUET
      // =========================
      dfSeleccion.write
        .mode("overwrite")
        .parquet("output/parquet")

      logger.info("Archivo Parquet guardado")

    } catch {
      case e: Exception =>
        logger.error("Error durante la ejecución del job", e)
    } finally {
      spark.stop()
      logger.info("Spark finalizado correctamente")
    }
  }
}

