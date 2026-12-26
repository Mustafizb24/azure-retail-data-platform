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

event_timestamp: 1 January 2026 + 1 hour per product, ordered