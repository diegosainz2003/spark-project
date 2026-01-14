package com.company.project

import org.apache.spark.sql.SparkSession

object ActividadInicial {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("LeerTXTLocal")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // ⚠️ Ruta RELATIVA a la raíz del proyecto
    val rutaFichero = "data/ejemplo.txt"

    // Leer TXT
    val df = spark.read.text(rutaFichero)

    // Mostrar contenido
    df.show(truncate = false)

    spark.stop()
  }
}
