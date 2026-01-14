from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("SparkLocalDev")
    .master("local[*]")
    .config("spark.driver.memory", "4g")
    .config("spark.executor.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.driver.host", "127.0.0.1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("Spark iniciado correctamente")
print(spark.version)
