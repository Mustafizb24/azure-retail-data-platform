import os
from dotenv import load_dotenv
from azure.cosmos import CosmosClient
from pyspark.sql import functions as F
import sys
from pathlib import Path

# Find the shared Spark setup in phase1_lakehouse
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase1_lakehouse"))
from spark_session import get_spark, adls_path

load_dotenv()

# Read silver and keep the 6 required fields
spark = get_spark("cosmos-upsert")
silver_df = spark.read.format("delta").load(adls_path("silver", "electronics"))

docs_df = (silver_df
           .select(F.col("record_id").alias("id"), "product_id", "category",
                   "primary_metric", "secondary_metric", "target_label")
           .orderBy(F.col("product_id").cast("int"))
           .limit(1000)
           )

rows = docs_df.collect()
print(f"Prepared {len(rows)} documents from Silver")

# Connect to the cosmos container
client = CosmosClient(os.environ["COSMOS_ENDPOINT"], credential=os.environ["COSMOS_KEY"])
container = client.get_database_client("ElectronicsDB").get_container_client("products")

# Upsert each document and track RU cost
upserted = skipped = 0
total_ru = 0.0
for row in rows:
    doc = {
        "id": row["id"],
        "product_id": row["product_id"],
        "category": row["category"],
        "primary_metric": float(row["primary_metric"]),
        "secondary_metric": float(row["secondary_metric"]),
        "target_label": int(row["target_label"]),
    }

    try:
        container.upsert_item(doc)
        total_ru += float(container.client_connection.last_response_headers["x-ms-request-charge"])
        upserted += 1
        if upserted % 200 == 0:
            print(f"Upserted {upserted} documents")
    except Exception as error:
        skipped +=1
        print(f"Failed {doc['id']}: {error}")

# Summary log for report
print(f"Complete: {upserted} upserted, {skipped} skipped")
print(f"Total {total_ru:.2f} RU, average {total_ru / max(upserted, 1):.2f} RU per document")
spark.stop()




