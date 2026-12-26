# Tools: read.env, start Spark, add Delta lake
import os
import sys
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

# Load storage account and key from .env (key never in code)
load_dotenv()
ACCOUNT = os.environ["AZURE_STORAGE_ACCOUNT"]
KEY = os.environ["AZURE_STORAGE_KEY"]
os.environ["PYSPARK_PYTHON"] = sys.executable

# Start Spark with Delta switched on and a login to ADLS
def get_spark(app_name="bda-cw2"):

    builder = (
        SparkSession.builder.appName(app_name)
        # Enables Delta commands (e.g. MERGE) and Delta tables
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Spark's login to my ADLS storage account
        .config(f"spark.hadoop.fs.azure.account.key.{ACCOUNT}.dfs.core.windows.net", KEY)       
    )

    # Start Spark + downloading the connector to understand the ADLS Gen 2 address paths
    return configure_spark_with_delta_pip(
        builder, extra_packages=["org.apache.hadoop:hadoop-azure:3.3.4"]
    ).getOrCreate()

# Builds an ADLS address with both container and folder
def adls_path(container, folder = ""):
    return f"abfss://{container}@{ACCOUNT}.dfs.core.windows.net/{folder}"