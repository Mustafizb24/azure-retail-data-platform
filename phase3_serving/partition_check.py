from pyspark.sql import functions as F
import sys
from pathlib import Path

# Find the shared Spark setup in phase1_lakehouse
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase1_lakehouse"))
from spark_session import get_spark, adls_path

spark = get_spark("partition-check")
silver_df = spark.read.format("delta").load(adls_path("silver", "electronics"))

# Same 1000 documents that were loaded into cosmos
docs_df = silver_df.orderBy(F.col("product_id").cast("int")).limit(1000)

# Compare cardinality and skew for each candidate key
for key in ["product_id", "category"]:
    per_value = docs_df.groupBy(key).count()
    stats = per_value.agg(
        F.count("*").alias("distinct_values"),
        F.min("count").alias("min_docs"),
        F.max("count").alias("max_docs"),
        F.avg("count").alias("avg_docs"),
    ).first()
    skew = stats["max_docs"] / stats ["avg_docs"]
    print(f"/{key}: {stats['distinct_values']} distinct values, "
          f"docs per value min {stats['min_docs']} / max {stats['max_docs']} / "
          f"avg {stats['avg_docs']:.1f}, skew(max/avg) {skew:.2f}")


# Show how the 1000 documents split across categories
docs_df.groupBy("category").count().orderBy("count", ascending=False).show()
spark.stop()