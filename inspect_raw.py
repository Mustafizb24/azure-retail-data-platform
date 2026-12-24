import pandas as pd

df = pd.read_csv("data/raw/consumer_electronics_sales_data.csv")

print("Shape:", df.shape)
df.info()
print("Missing values:", df.isnull().sum().sum())
print(df.head(3))