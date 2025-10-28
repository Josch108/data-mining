"""
EDA de calidad de datos:
- Compara datos crudos (raw_dirty) vs datos limpios (cleaned.events)
- Resume nulos, tipos y distribución de valores
- Da ejemplos concretos de limpieza
"""

from pymongo import MongoClient
import pandas as pd
import matplotlib.pyplot as plt
from datetime import datetime

# ---------- 1. Conexión a Mongo ----------
client = MongoClient("mongodb://localhost:27017")
db = client["streaming_project"]

raw_coll = db["raw_dirty"]
clean_coll = db["cleaned.events"]

# ---------- 2. Descarga de muestras ----------
raw_df = pd.DataFrame(list(raw_coll.find().limit(1000)))
clean_df = pd.DataFrame(list(clean_coll.find().limit(1000)))

print("=== Shapes ===")
print("raw_dirty:", raw_df.shape)
print("cleaned.events:", clean_df.shape)
print()

# ---------- 3. Vista rápida ----------
print("=== RAW SAMPLE ===")
print(raw_df.head(5))
print()

print("=== CLEAN SAMPLE ===")
print(clean_df.head(5))
print()

# ---------- 4. Métricas de calidad: % nulos ----------
def percent_nulls(df: pd.DataFrame):
    return (df.isna().mean() * 100).round(2)

print("=== % NULOS POR COLUMNA (RAW) ===")
print(percent_nulls(raw_df))
print()

print("=== % NULOS POR COLUMNA (CLEAN) ===")
print(percent_nulls(clean_df))
print()

# ---------- 5. Intento de merge para comparar antes / después ----------
# asumimos que event_id es la key primaria
cols_to_compare = ["event_id", "entity_id", "timestamp", "value"]

raw_small = raw_df[[c for c in cols_to_compare if c in raw_df.columns]].copy()
clean_small = clean_df[[c for c in cols_to_compare if c in clean_df.columns]].copy()

merged = pd.merge(
    raw_small,
    clean_small,
    on="event_id",
    suffixes=("_raw", "_clean"),
    how="inner"
)

print("=== COMPARACIÓN RAW vs CLEAN (primeros 10) ===")
print(merged.head(10))
print()

# ---------- 6. Conversión de tipos ----------
# valor numérico limpio
if "value" in clean_df.columns:
    clean_df["value_numeric"] = pd.to_numeric(clean_df["value"], errors="coerce")

# timestamp a datetime si no lo está aún
def to_dt(x):
    if isinstance(x, datetime):
        return x
    try:
        return pd.to_datetime(x)
    except Exception:
        return pd.NaT

if "timestamp" in raw_df.columns:
    raw_df["ts_parsed"] = raw_df["timestamp"].apply(to_dt)

if "timestamp" in clean_df.columns:
    clean_df["ts_parsed"] = clean_df["timestamp"].apply(to_dt)

# ---------- 7. Distribución de 'value' limpio ----------
if "value_numeric" in clean_df.columns:
    plt.figure()
    clean_df["value_numeric"].plot(kind="hist", bins=20)
    plt.title("Distribución de 'value' después de limpieza")
    plt.xlabel("value (float)")
    plt.ylabel("frecuencia")
    plt.tight_layout()
    plt.show()

# ---------- 8. Conteo de estatus/anomalías si existen ----------
if "status" in clean_df.columns:
    print("=== Conteo status limpio ===")
    print(clean_df["status"].value_counts(dropna=False))
    print()

if "status" in raw_df.columns:
    print("=== Conteo status raw ===")
    print(raw_df["status"].value_counts(dropna=False))
    print()

print("✅ EDA listo. Usa este output y el histograma en tu README.")
