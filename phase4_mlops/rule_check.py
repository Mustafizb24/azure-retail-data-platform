import pandas as pd
from sklearn.tree import DecisionTreeClassifier, export_text

# Same split as prep_split.py: sort by ProductID, first 7,200 train, last 1,800 test
df = pd.read_csv("data/raw/consumer_electronics_sales_data.csv").sort_values("ProductID")
train, test = df.iloc[:7200], df.iloc[7200:]


features = ["CustomerGender", "CustomerSatisfaction", "CustomerAge"]

# A tiny tree: at most 3 yes/no questions per row
tree = DecisionTreeClassifier(max_depth=3, random_state=0)
tree.fit(train[features], train["PurchaseIntent"])

print(export_text(tree, feature_names=features))
print(f"Train accuracy: {tree.score(train[features], train['PurchaseIntent']):.3f}")
print(f"Test accuracy:  {tree.score(test[features], test['PurchaseIntent']):.3f}")