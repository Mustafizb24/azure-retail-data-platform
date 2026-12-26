import sys
from pathlib import Path

# Find the shared Spark setup in phase1_lakehouse
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase1_lakehouse"))
from spark_session import get_spark, adls_path

spark = get_spark("export-silver")
silver_df = spark.read.format("delta").load(adls_path("silver", "electronics"))

# Keep the fields needed for the 3 KQL queries
export_df = silver_df.select(
    "record_id", "product_id", "category", "ProductBrand", 
    "primary_metric", "secondary_metric", "target_label", 
    "event_timestamp", "summary_context"
)

# Convert to pandas and save one CSV for ADX
pdf = export_df.toPandas()
pdf.to_csv("silver_electronics.csv", index=False)
print(f"Exported {len(pdf)} rows to silver_electronics.csv")
spark.stop()