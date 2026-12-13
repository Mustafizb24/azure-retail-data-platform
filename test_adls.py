from spark_session import get_spark, adls_path

spark = get_spark("adls-test")
path = adls_path("bronze", "_connection_test")

spark.range(5).write.format("delta").mode("overwrite").save(path)
spark.read.format("delta").load(path).show()
print("ADLS connection OK", path)

spark.stop()