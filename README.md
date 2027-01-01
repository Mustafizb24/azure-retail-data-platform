Azure Retail Data Platform

Coursework 2 for 6DATA006W Big Data Analytics

Student ID: w2066721\
Last digit: 1 so Track ODD (Consumer Electronics Sales)\
Video: https://youtu.be/kctoDun6ukY

Dataset

I have used the Consumer Electronics Sales dataset from Kaggle by rabieelkharoua accessed 10 November 2026.

Dataset link: https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset\
File: consumer_electronics_sales_data.csv (9 columns, 9,000 rows, no nulls)\
Licence: CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/)

Columns: ProductID, ProductCategory, ProductBrand, ProductPrice, CustomerAge, CustomerGender, PurchaseFrequency, CustomerSatisfaction, PurchaseIntent

The following command downloads the file into data/raw. It must then be uploaded to the raw folder in the bronze container within ADLS.

kaggle datasets download -d rabieelkharoua/consumer-electronics-sales-dataset --unzip -p data/raw

Raw to Silver

In the file phase1_lakehouse/silver.py the following fields are taken from the raw data and also all the other fields are taken from the raw data:

record_id = "ODD-" + ProductID\
product_id = ProductID\
category = ProductCategory\
primary_metric = ProductPrice (assumed to be in USD)\
secondary_metric = CustomerSatisfaction (1-5)\
target_label = PurchaseIntent (0/1)\
scd_value = ProductPrice

Artificial data (not from Kaggle)

event_timestamp: 1 January 2026 + 1 hour for each product and ordered by ProductID\
summary_context: A sentence including the price, satisfaction, brand and category\
SCD Type 2 changes: A 10% increase in price for the first 500 products\
Streaming events: Artificially created from the Silver data with a seed of 2066721 including event types, latencies and timestamps

LLM used

gpt-4.1-mini (2025-04-14) using Microsoft Foundry as Global Standard in Switzerland North

Prerequisites

Python 3.11 and Java 17 are required.

pip install -r requirements.txt

An env file must be created in the root of the project with the following values (not pushed to GitHub):

Storage:\
AZURE_STORAGE_ACCOUNT\
AZURE_STORAGE_KEY

Event Hubs:\
event_hub_connection_string\
event_hub_name

Cosmos DB:\
COSMOS_ENDPOINT\
COSMOS_KEY\
COSMOS_READ_KEY

LLM:\
AZURE_OPENAI_ENDPOINT\
AZURE_OPENAI_API_KEY\
AZURE_OPENAI_DEPLOYMENT

Content Safety:\
CONTENT_SAFETY_ENDPOINT\
CONTENT_SAFETY_KEY

To run all the phases from the root of the project:

Phase 1: bronze, silver, gold, scd2, rdd_vs_df

python phase1_lakehouse/bronze.py

Phase 2: producer (Azure resources for streaming must first be set up)

Phase 3: cosmos_upsert, partition_check, ru_benchmark, export_silver_csv

Phase 4: prep_split, rule_check, llm_inference, content_safety_check

pytest tests -v

streamlit run phase3_serving/app.py