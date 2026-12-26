from pyspark.sql import Window
from pyspark.sql.functions import col,lit, concat, trim, format_string, row_number, expr
from spark_session import get_spark, adls_path

spark = get_spark("silver")

bronze_path = adls_path("bronze", "electronics")
silver_path = adls_path("silver", "electronics")

# Read the Bronze table (each layer reads the one before)
df = spark.read.format("delta").load(bronze_path)
bronze_count = df.count()

df = (
    #Converts text columns to their real types
    df.withColumn("ProductID", col("ProductID").cast("int"))
    .withColumn("ProductPrice", col("ProductPrice").cast("double"))
    .withColumn("CustomerAge", col("CustomerAge").cast("int"))
    .withColumn("CustomerGender", col("CustomerGender").cast("int"))
    .withColumn("PurchaseFrequency", col("PurchaseFrequency").cast("int"))
    .withColumn("CustomerSatisfaction", col("CustomerSatisfaction").cast("int"))
    .withColumn("PurchaseIntent", col("PurchaseIntent").cast("int"))
)

# Reject rows with a missing or invalid ID
df_valid = df.filter(col("ProductID").isNotNull())
rejected = bronze_count - df_valid.count()

# Number product in ID order (used to generate the date)
w = Window.orderBy("ProductID")
df_valid = df_valid.withColumn("rank", row_number().over(w) - 1)

# Add the standard columns noted in the brief, keeping originals for auditability
df_silver = (
    df_valid
    .withColumn("record_id", concat(lit("ODD-"), col("ProductID").cast("string")))
    .withColumn("product_id", col("ProductID").cast("string"))
    .withColumn("category", trim(col("ProductCategory")))
    .withColumn("primary_metric", col("ProductPrice"))
    .withColumn("secondary_metric", col("CustomerSatisfaction").cast("double"))
    .withColumn("target_label", col("PurchaseIntent"))

    # Generated: 1 Jan 2026 + 1 hour per product so it's deterministic with no randomness
    .withColumn("event_timestamp",
                expr("timestampadd(HOUR, rank, timestamp'2026-01-01 00:00:00')"))

    # Generated: factual sentence from the row's own values
    .withColumn("summary_context", format_string(
        "%s %s priced at %.2f with customer satisfaction %d/5.",
        col("ProductBrand"), col("ProductCategory"),
        col("ProductPrice"), col("CustomerSatisfaction")))
    .withColumn("scd_value", col("ProductPrice"))
    .withColumn("generated_fields", lit(
        "record_id=ODD-+ProductID; event_timestamp=synthetic, 2026-01-01 + 1h per "
        "ProductID rank; summary_context=generated from native fields"))
    .drop("rank")
)

# Save as Delta table, this can get partitioned by category
df_silver.write.format("delta").mode("overwrite").partitionBy("category").save(silver_path)

# Evidence: counts, rejected rows, schema, sample, rows per category
df_check = spark.read.format("delta").load(silver_path)
print("Bronze rows:", bronze_count)
print("Rejected (invalid product_id):", rejected)
print("Silver rows:", df_check.count())
distinct_ids = df_check.select("record_id").distinct().count()
print("Unique record_ids:", distinct_ids, "of", df_check.count())
df_check.printSchema()
df_check.select("record_id", "product_id", "category", "primary_metric",
                "secondary_metric", "target_label", "event_timestamp",
                "summary_context").show(5, truncate = False)
df_check.groupBy("category").count().show()

spark.stop()