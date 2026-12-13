from pyspark.sql.functions import col,count,avg,round as spark_round
from spark_session import get_spark, adls_path

spark = get_spark("gold")

silver_path = adls_path("silver", "electronics")
product_path = adls_path("gold", "product_summary")
category_path = adls_path("gold", "category_summary")

# Reading Silver table (previous medallion)
df = spark.read.format("delta").load(silver_path)

#Per product every count is 1 as each product appears once due to the product id
df_product = (
    df.groupBy("category", "product_id")
    .agg(
        count("*").alias("record_count"),
        avg("primary_metric").alias("avg_primary_metric"),
        avg("secondary_metric").alias("avg_secondary_metric"),
        # Average of a 0/1 column = share who intended to buy
        avg("target_label").alias("positive_target_rate"),
    )
)

# Per category - the meaningful averages
df_category = (
    df.groupBy("category")
    .agg(
        count("*").alias("record_count"),
        spark_round(avg("primary_metric"), 2).alias("avg_primary_metric"),
        spark_round(avg("secondary_metric"), 2).alias("avg_secondary_metric"),
        spark_round(avg("target_label"), 4).alias("positive_target_rate"),
    )
    .orderBy("category")
)

# Save both gold tables as Delta
df_product.write.format("delta").mode("overwrite").save(product_path)
df_category.write.format("delta").mode("overwrite").save(category_path)

gold_product = spark.read.format("delta").load(product_path)
print("Product summary rows:", gold_product.count())
#Proof every product appears exactly once
print("Products with record_count != 1:",
      gold_product.filter(col("record_count") != 1).count())
gold_product.show(5, truncate=False)

spark.read.format("delta").load(category_path).show(truncate=False)

spark.stop()