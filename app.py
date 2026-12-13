import os
import pandas as pd
import streamlit as st
from dotenv import load_dotenv
from azure.cosmos import CosmosClient
import plotly.express as px

load_dotenv()
st.set_page_config(page_title="Electronics Operations Dashboard", layout="wide")

# One shared cosmos connection for the whole app
@st.cache_resource
def get_container():
    client = CosmosClient(os.environ["COSMOS_ENDPOINT"], credential=os.environ["COSMOS_READ_KEY"])
    return client.get_database_client("ElectronicsDB").get_container_client("products")

# Load all product documents once, reuse for 60 seconds
@st.cache_data(ttl=60)
def load_products():
    query = ("SELECT c.id, c.product_id, c.category, c.primary_metric, "
             "c.secondary_metric, c.target_label FROM c")
    items = list(get_container().query_items(query=query, enable_cross_partition_query=True))
    return pd.DataFrame(items)

df = load_products()

st.title("Consumer Electronics - Operational Dashboard")
st.caption(f"{len(df)} product documents loaded from Cosmos DB (ElectronicsDB / products)")

# Category filter in the sidebar
categories = ["All"] + sorted(df["category"].unique().tolist())
selected = st.sidebar.selectbox("Product category", categories)

filtered = df if selected == "All" else df[df["category"] == selected]
st.metric("Products shown", len(filtered))

# distribution of satisfaction scores for the selected category
score_counts = filtered["secondary_metric"].value_counts().sort_index().reset_index()
score_counts.columns = ["satisfaction_score", "products"]

fig = px.bar(score_counts, x="satisfaction_score", y="products",
             title=f"Customer satisfaction distribution - {selected}",
             labels={"satisfaction_score": "Customer satisfaction (1-5 score)",
                     "products": "Number of products"})
st.plotly_chart(fig, use_container_width=True)

# 10 lowest-rated products, ties broken by highest price
lowest = (filtered.sort_values(["secondary_metric", "primary_metric"], ascending=[True, False])
          .head(10)[["product_id", "category", "secondary_metric", "primary_metric", "target_label"]]
          .rename(columns={"product_id": "Product ID", 
                           "category" : "Category", 
                           "secondary_metric": "Satisfaction (1-5 score)",
                           "primary_metric": "Price (USD)",
                           "target_label" : "Purchase intent (1 = yes)"}))
lowest["Price (USD)"] = lowest["Price (USD)"].round(2)

st.subheader(f"10 lowest-rated products - {selected}")
st.caption("Sorted by satisfaction (lowest first); ties broken by highest price")
st.dataframe(lowest, hide_index=True, use_container_width=True)