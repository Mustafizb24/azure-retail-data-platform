import pandas as pd
from pathlib import Path

# Original, unmodified Kaggle file (native observations only)
raw = Path("data/raw/consumer_electronics_sales_data.csv")
out = Path("phase4_mlops/data")
out.mkdir(parents=True, exist_ok=True)

features = ["ProductCategory", "ProductBrand", "ProductPrice", "CustomerAge",
            "CustomerGender", "PurchaseFrequency", "CustomerSatisfaction"]

target = "PurchaseIntent"

df = pd.read_csv(raw).sort_values("ProductID")  #ProductID order = our time order
cut = int(len(df) * 0.8)       #80% train 20% test split
train, test = df.iloc[:cut], df.iloc[cut:]

# Keep only the 7 native features + target (ProductID dropped: it's a row ID)
train[features + [target]].to_csv(out / "train.csv", index=False)
test[features + [target]].to_csv(out / "test.csv", index = False)

print("Total rows:", len(df))
print("Train:", len(train), "│ intent rate:", round(train[target].mean(), 3))
print("Test:", len(test), "│ intent rate:", round(test[target].mean(), 3))