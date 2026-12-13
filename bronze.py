from pyspark.sql.functions import current_timestamp, input_file_name, lit
from spark_session import get_spark, adls_path

# Start Spark
spark = get_spark("bronze")

# Raw CSV location in ADLS and where the Bronze table will go
source_path = adls_path("bronze", "raw/consumer_electronics_sales_data.csv")
bronze_path = adls_path("bronze", "electronics")

# Read the CSV as text only, so Bronze stays unaltered
df_raw = spark.read.option("header", "true").csv(source_path)

# Add audit columns: when loaded, which file, which dataset and the date accessed
df_bronze = (
    df_raw  
    .withColumn("ingest_timestamp", current_timestamp())
    .withColumn("source_file", input_file_name())
    .withColumn("source_dataset",
                lit("kaggle:rabieelkharoua/consumer-electronics-sales-dataset"))
    .withColumn("source_accessed", lit("2026-11-10"))   
)

# Save as aa Delta table (action: Spark does the work here)
df_bronze.write.format("delta").mode("overwrite").save(bronze_path)

#Evidence: row counts should match, plus scheme and sample rows
df_check = spark.read.format("delta").load(bronze_path)
print("Raw CSV rows:", df_raw.count())
print("Bronze rows:", df_check.count())
df_check.printSchema()
df_check.show(5, truncate = False)

spark.stop()