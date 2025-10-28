"""
feature_engineering.py
Generates engineered features from curated.events and stores them in curated.features.
"""

from pymongo import MongoClient
import pandas as pd
import numpy as np

client = MongoClient("mongodb://localhost:27017")
db = client["streaming_project"]

def load_curated():
    df = pd.DataFrame(list(db["curated.events"].find()))
    if "timestamp" in df.columns:
        df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
    if "value" in df.columns:
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
    return df

def engineer_features(df):
    if df.empty:
        return df

    df.sort_values(["entity_id", "timestamp"], inplace=True)

    def per_entity(g):
        g["rolling_mean_5"] = g["value"].rolling(5, min_periods=1).mean()
        g["rolling_std_5"] = g["value"].rolling(5, min_periods=1).std()
        g["rolling_min_5"] = g["value"].rolling(5, min_periods=1).min()
        g["rolling_max_5"] = g["value"].rolling(5, min_periods=1).max()
        g["rate_of_change"] = g["value"].diff()
        g["inter_arrival_seconds"] = g["timestamp"].diff().dt.total_seconds()

        # Percentile 90 activity threshold
        running_p90 = []
        vals = []
        for v in g["value"]:
            vals.append(v)
            running_p90.append(np.nanpercentile(vals, 90))
        g["is_high_activity"] = g["value"] > running_p90
        return g

    df = df.groupby("entity_id", group_keys=False).apply(per_entity)
    return df

def write_features(df):
    records = df.to_dict("records")
    if records:
        db["curated.features"].delete_many({})
        db["curated.features"].insert_many(records)
        print(f"Inserted {len(records)} feature rows ✅")

def run():
    df = load_curated()
    features = engineer_features(df)
    write_features(features)

if __name__ == "__main__":
    run()
