from pyspark.sql.functions import lit, col
from spark_session import get_spark, adls_path

spark = get_spark("scd2")

# Loading the cleaned silver table as the source for the dimension
df_silver = spark.read.format("delta").load(adls_path("silver", "electronics"))

# Location of the SCD2 dimension table in ADLS
dim_product_path = adls_path("silver", "dim_product_state")

# Initial version to keep product_id_price, every row starts as the current versino
# Fixed valid_from so it's deterministic and matches the event timeline; valid to empty until replaced

df_dim_initial = df_silver.select("product_id", "scd_value") \
    .withColumn("is_current", lit(True)) \
    .withColumn("valid_from", lit('2026-01-01').cast('timestamp')) \
    .withColumn("valid_to", lit(None).cast('timestamp'))

#Save as Delta, partitioned by is_current so queries on live rows skip old versions
df_dim_initial.write.format("delta").mode("overwrite").partitionBy("is_current").save(dim_product_path)

#Evidecne to see row count and sample of the intial dimension
print("Initial Dim_ProductState SCD2 table created.")
print("Rows:", df_dim_initial.count())
df_dim_initial.limit(5).show()

# Generating the change Batch
from pyspark.sql.functions import col

df_updates = df_silver.orderBy(col("product_id").cast("int")).limit(500) \
    .select("product_id", (col("scd_value") * 1.10).alias("scd_value"))

print("Incoming updates")
df_updates.show()

# Isolating the changed records
products = spark.read.format("delta").load(dim_product_path)

df_new_versions = df_updates.alias("updates") \
    .join(
        products.alias("products"),
        "product_id"
    ) \
    .where("products.is_current = true AND updates.scd_value <> products.scd_value") \
    .select(col("updates.*"))

df_new_versions.show()
print("Changed products detected:", df_new_versions.count())

# Creating a stage table for both close and insert
df_new_versions.createOrReplaceTempView("product_updates")

df_staged = spark.sql("""
    SELECT product_id AS merge_key, product_id, scd_value FROM product_updates
    UNION ALL
    SELECT NULL AS merge_key, product_id, scd_value FROM product_updates
""")
df_staged = df_staged.localCheckpoint()
df_staged.createOrReplaceTempView("product_updates_for_merge")
print("Staged rows:", df_staged.count())

sample_id = "5990"
print("BEFORE MERGE")
spark.read.format("delta").load(dim_product_path) \
    .filter(col("product_id") == sample_id) \
    .show()

#Single atomic merge
spark.sql(f"""
    MERGE INTO delta.`{dim_product_path}` AS target
    USING product_updates_for_merge AS source
    ON target.product_id = source.merge_key

    WHEN MATCHED AND target.is_current = true THEN
        UPDATE SET
            is_current = false,
            valid_to = timestamp'2026-06-01 00:00:00'
    
    WHEN NOT MATCHED THEN
        INSERT (product_id, scd_value, is_current, valid_from, valid_to)
        VALUES (source.product_id, source.scd_value, true, timestamp'2026-06-01 00:00:00', NULL)
""")
print("SCD MERGE process complete.")

spark.read.format("delta").load(dim_product_path).createOrReplaceTempView("silver_dim_product")

print("AFTER MERGE:")
spark.sql(f"""
    SELECT product_id, scd_value, is_current, valid_from, valid_to
    FROM silver_dim_product
    WHERE product_id = '{sample_id}'
    ORDER BY valid_from
""").show()

spark.sql("""
    SELECT is_current, COUNT(*) AS row_count
    FROM silver_dim_product
    GROUP BY is_current
""").show()

spark.sql(f"DESCRIBE HISTORY delta.`{dim_product_path}`") \
    .select("version", "operation").show(5)