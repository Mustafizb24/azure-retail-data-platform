import time
from pyspark.sql.functions import col
from spark_session import get_spark, adls_path

spark = get_spark("rdd_vs_df")

df_silver = spark.read.format("delta").load(adls_path("silver", "electronics"))
df_silver.cache()
print("Silver rows cached:", df_silver.count())

# Running the RDD version
start = time.time()

rdd_counts = (
    df_silver.rdd
    .filter(lambda row: row["CustomerSatisfaction"] <= 2)
    .map(lambda row: ((row["category"], row["ProductBrand"]), 1))
    .reduceByKey(lambda a, b: a + b)
)
rdd_result = rdd_counts.collect()

rdd_time = time.time() - start

print("RDD result:")
for key, count in sorted(rdd_result):
    print(key, count)

print("RDD lineage:")
print(rdd_counts.toDebugString().decode("utf-8"))
print(f"RDD time: {rdd_time:.3f} seconds")

# Now running the Dataframe version
start = time.time()

df_counts = (
    df_silver
    .filter(col("CustomerSatisfaction") <= 2)
    .groupBy("category", "ProductBrand")
    .count()
)
df_result = df_counts.collect()

df_time = time.time() - start

print("DataFrame result:")
df_counts.orderBy("category", "ProductBrand").show(30)

df_counts.explain(True)
print(f"DataFrame time: {df_time:.3f} seconds")

input("Open http://localhost:4040 for the Spark UI, then press Enter to finish")
