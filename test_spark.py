
from pyspark.sql import SparkSession              
from delta import configure_spark_with_delta_pip  


builder = (
    SparkSession.builder.appName("setup-test")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()   

df = spark.range(5)                               

df.write.format("delta").mode("overwrite").save("/tmp/delta_test")
spark.read.format("delta").load("/tmp/delta_test").show()

print("Spark", spark.version, "+ Delta OK")
spark.stop()                                       