# Azure Retail Data Platform

Coursework 2 for 6DATA006W Big Data Analytics.

Student ID: w2066721 (last digit 1, so Track ODD - Consumer Electronics Sales)

Video demo: TO ADD

# Azure Retail Data Platform

Coursework 2 for 6DATA006W Big Data Analytics

Student ID: w2066721 (last digit 1, so Track ODD - Consumer Electronics Sales)

Video demo: TO ADD

## Dataset

I used the Consumer Electronics Sales dataset from Kaggle by rabieelkharoua (accessed 10 November 2026).

Link: https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset

File: consumer_electronics_sales_data.csv (9 columns, 9,000 rows, no nulls)

Licence: CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/)

Columns: ProductID, ProductCategory, ProductBrand, ProductPrice, CustomerAge, CustomerGender, PurchaseFrequency, CustomerSatisfaction, PurchaseIntent

kaggle datasets download -d rabieelkharoua/consumer-electronics-sales-dataset --unzip -p data/raw

This file must also be uploaded into the bronze container in ADLS in a folder called raw.

## Folders

phase1_lakehouse - Bronze, Silver, Gold, SCD Type 2 and RDD vs DataFrame

phase2_streaming - event producer, Stream Analytics query and alert function

phase3_serving - Cosmos DB, KQL queries and the Streamlit dashboard

phase4_mlops - AutoML split, rule check, LLM summary and Content Safety

tests - unit tests run by GitHub Actions with every push

## Raw to Silver

Transformed in phase1_lakehouse/silver.py. All the original fields are retained.

record_id = "ODD-" + ProductID

product_id = ProductID

category = ProductCategory

primary_metric = ProductPrice (assumed to be in USD)

secondary_metric = CustomerSatisfaction (1-5)

target_label = PurchaseIntent (0/1)

scd_value = ProductPrice

## Artificially generated data (not from Kaggle)

event_timestamp: 1 January 2026 + 1 hour per product, ordered by ProductID

summary_context: a sentence containing the product details (price, satisfaction, brand and category)

SCD Type 2: 10% increase in price for the first 500 products

Streaming data: generated from the Silver data using seed 2066721. Timestamps, latency and event type are all artificial.

## Setup

Requires Java 17 and Python 3.11

```
pip install -r requirements.txt
```

A .env file should also be created in the root containing the following keys (not uploaded to GitHub):

AZURE_STORAGE_ACCOUNT, AZURE_STORAGE_KEY, event_hub_connection_string, event_hub_name, COSMOS_ENDPOINT, COSMOS_KEY, COSMOS_READ_KEY, AZURE_OPENAI_ENDPOINT, AZURE_OPENAI_API_KEY, AZURE_OPENAI_DEPLOYMENT, CONTENT_SAFETY_ENDPOINT, CONTENT_SAFETY_KEY

## Running it

Run everything from the root folder, for example:

```
python phase1_lakehouse/bronze.py
```

Order: bronze, silver, gold, scd2, rdd_vs_df, producer, cosmos_upsert, partition_check, ru_benchmark, export_silver_csv, prep_split, rule_check, llm_inference, content_safety_check

The producer needs Event Hubs, Stream Analytics and the function deployed first.

Dashboard and tests:

```
streamlit run phase3_serving/app.py
pytest tests -v
```