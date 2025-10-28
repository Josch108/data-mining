import pandas as pd
from pymongo import MongoClient
import numpy as np

"""
transform_pipeline.py

This script:
1. Loads cleaned data from MongoDB:
   - cleaned.events
   - cleaned.metadata
   - cleaned.reference

2. Merges them into a curated, enriched dataset:
   - joins on entity_id
   - standardizes timestamps / numeric types
   - creates derived fields:
        value_delta
        z_score
        is_outlier
        event_duration_sec
        revenue
        day_of_week

3. Writes the final result to:
   - curated.events
"""


# ==========================
# MONGO CONFIG
# ==========================

MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "streaming_project"

EVENTS_COLLECTION_IN = "cleaned.events"
METADATA_COLLECTION_IN = "cleaned.metadata"
REFERENCE_COLLECTION_IN = "cleaned.reference"

CURATED_COLLECTION_OUT = "curated.events"


def get_db():
    client = MongoClient(MONGO_URI)
    return client[DB_NAME]


# ==========================
# LOADERS
# ==========================

def load_cleaned_collections(db):
    """
    Read cleaned collections from MongoDB into pandas DataFrames.
    """

    events_df = pd.DataFrame(list(db[EVENTS_COLLECTION_IN].find()))
    metadata_df = pd.DataFrame(list(db[METADATA_COLLECTION_IN].find()))
    reference_df = pd.DataFrame(list(db[REFERENCE_COLLECTION_IN].find()))

    # Drop MongoDB _id column if present
    for df in [events_df, metadata_df, reference_df]:
        if "_id" in df.columns:
            df.drop(columns=["_id"], inplace=True)

    return events_df, metadata_df, reference_df


# ==========================
# STANDARDIZATION HELPERS
# ==========================

def normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    """
    Ensure consistent snake_case columns with no leading/trailing spaces.
    """
    if df.empty:
        return df
    df = df.rename(columns={c: c.strip().lower().replace(" ", "_") for c in df.columns})
    return df


def coerce_common_types(events_df, metadata_df, reference_df):
    """
    Make sure important columns have consistent types:
    - entity_id as string lowercase trimmed
    - timestamp to datetime
    - numeric columns to float
    """

    def normalize_entity_id(col):
        return (
            col.astype(str)
            .str.strip()
            .str.lower()
            .replace({"none": np.nan})  # "None" string -> NaN
        )

    # entity_id
    for df in [events_df, metadata_df, reference_df]:
        if "entity_id" in df.columns:
            df["entity_id"] = normalize_entity_id(df["entity_id"])

    # timestamps in events
    if "timestamp" in events_df.columns:
        events_df["timestamp"] = pd.to_datetime(events_df["timestamp"], errors="coerce")

    # try convert typical start/end timestamps if they exist
    for ts_col in ["start_ts", "end_ts", "updated_at"]:
        if ts_col in events_df.columns:
            events_df[ts_col] = pd.to_datetime(events_df[ts_col], errors="coerce")
        if ts_col in metadata_df.columns:
            metadata_df[ts_col] = pd.to_datetime(metadata_df[ts_col], errors="coerce")
        if ts_col in reference_df.columns:
            reference_df[ts_col] = pd.to_datetime(reference_df[ts_col], errors="coerce")

    # numeric value in events
    if "value" in events_df.columns:
        events_df["value"] = pd.to_numeric(events_df["value"], errors="coerce")

    # numeric baselines in reference
    if "baseline_mean" in reference_df.columns:
        reference_df["baseline_mean"] = pd.to_numeric(
            reference_df["baseline_mean"], errors="coerce"
        )
    if "baseline_std" in reference_df.columns:
        reference_df["baseline_std"] = pd.to_numeric(
            reference_df["baseline_std"], errors="coerce"
        )

    return events_df, metadata_df, reference_df


# ==========================
# ENRICH / MERGE
# ==========================

def build_curated(events_df, metadata_df, reference_df):
    """
    Merge events + metadata + reference on entity_id.
    Then compute derived fields.
    """

    # safety: keep only rows that have entity_id in events
    if "entity_id" not in events_df.columns:
        raise ValueError("[FATAL] events_df has no 'entity_id' column.")

    # merge events <- metadata
    if "entity_id" in metadata_df.columns and not metadata_df.empty:
        merged = events_df.merge(
            metadata_df,
            on="entity_id",
            how="left",
            suffixes=("", "_meta"),
        )
    else:
        merged = events_df.copy()

    # merge (events+metadata) <- reference
    if "entity_id" in reference_df.columns and not reference_df.empty:
        curated = merged.merge(
            reference_df,
            on="entity_id",
            how="left",
            suffixes=("", "_ref"),
        )
    else:
        curated = merged.copy()

    # ---------- Derived Feature: event_duration_sec ----------
    # if we have start_ts and end_ts in the merged df
    if "start_ts" in curated.columns and "end_ts" in curated.columns:
        curated["event_duration_sec"] = (
            pd.to_datetime(curated["end_ts"], errors="coerce")
            - pd.to_datetime(curated["start_ts"], errors="coerce")
        ).dt.total_seconds()

    # ---------- Derived Feature: revenue (price * quantity) ----------
    if "price" in curated.columns and "quantity" in curated.columns:
        curated["price"] = pd.to_numeric(curated["price"], errors="coerce")
        curated["quantity"] = pd.to_numeric(curated["quantity"], errors="coerce")
        curated["revenue"] = curated["price"] * curated["quantity"]

    # ---------- Derived Feature: day_of_week ----------
    # choose best timestamp column to extract day name
    ts_col = None
    for cand in ["timestamp", "ts", "event_ts", "start_ts"]:
        if cand in curated.columns:
            ts_col = cand
            break
    if ts_col:
        curated["day_of_week"] = pd.to_datetime(
            curated[ts_col], errors="coerce"
        ).dt.day_name()

    # ---------- Derived Feature: value_delta, z_score, is_outlier ----------
    # requires: value, baseline_mean, baseline_std
    if (
        "value" in curated.columns
        and "baseline_mean" in curated.columns
        and "baseline_std" in curated.columns
    ):
        curated["value_delta"] = (
            pd.to_numeric(curated["value"], errors="coerce")
            - pd.to_numeric(curated["baseline_mean"], errors="coerce")
        )

        # z_score = (value - baseline_mean) / baseline_std
        num = (
            pd.to_numeric(curated["value"], errors="coerce")
            - pd.to_numeric(curated["baseline_mean"], errors="coerce")
        )
        denom = pd.to_numeric(curated["baseline_std"], errors="coerce")

        curated["z_score"] = np.where(
            denom.isna() | (denom == 0),
            np.nan,
            num / denom
        )

        # is_outlier = abs(z_score) > 3
        curated["is_outlier"] = np.where(
            curated["z_score"].abs() > 3,
            True,
            False
        )

    # final cleanup: reset index
    curated = curated.reset_index(drop=True)
    return curated


# ==========================
# WRITE BACK TO MONGO
# ==========================

def write_curated(db, curated_df):
    """
    Store curated enriched dataset into MongoDB collection curated.events
    (overwrite for now).
    """
    if curated_df.empty:
        print("[INFO] Curated DataFrame is empty. Nothing to write.")
        return

    # convert timestamps to ISO strings because Mongo doesn't love numpy datetime64
    def safe_ts(x):
        try:
            return pd.to_datetime(x).isoformat()
        except Exception:
            return None

    curated_to_write = curated_df.copy()

    # try to convert any datetime-like columns to string
    for col in curated_to_write.columns:
        if np.issubdtype(curated_to_write[col].dtype, np.datetime64):
            curated_to_write[col] = curated_to_write[col].apply(safe_ts)

    records = curated_to_write.to_dict("records")

    # overwrite strategy: clear then insert
    db[CURATED_COLLECTION_OUT].delete_many({})  # careful: drops previous curated snapshot
    db[CURATED_COLLECTION_OUT].insert_many(records)

    print(f"[WRITE] inserted {len(records)} documents into {CURATED_COLLECTION_OUT}")


# ==========================
# MAIN ORCHESTRATION
# ==========================

def run():
    print("[STEP] Connecting to MongoDB...")
    db = get_db()

    print("[STEP] Loading cleaned collections from MongoDB...")
    events_df, metadata_df, reference_df = load_cleaned_collections(db)

    print(f"[DEBUG] loaded events_df shape: {events_df.shape}")
    print(f"[DEBUG] loaded metadata_df shape: {metadata_df.shape}")
    print(f"[DEBUG] loaded reference_df shape: {reference_df.shape}")

    print("[STEP] Normalizing columns...")
    events_df = normalize_columns(events_df)
    metadata_df = normalize_columns(metadata_df)
    reference_df = normalize_columns(reference_df)

    print("[STEP] Coercing common types (ids, timestamps, numerics)...")
    events_df, metadata_df, reference_df = coerce_common_types(
        events_df, metadata_df, reference_df
    )

    print("[STEP] Building curated/events enriched dataset...")
    curated_df = build_curated(events_df, metadata_df, reference_df)

    print("[STEP] Preview curated_df.head():")
    print(curated_df.head())

    print("[STEP] Writing curated.events to MongoDB...")
    write_curated(db, curated_df)

    print("✅ DONE. curated.events is updated in MongoDB.")


if __name__ == "__main__":
    run()
