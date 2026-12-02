# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Ingestion Bronze
# MAGIC Copie brute, sans correction, avec `_ingestion_date`, `_source_file` / `_source_api`, `_batch_id`.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import json
import os

import requests

BATCH_ID = str(uuid.uuid4())
print("batch :", BATCH_ID)


def techniques(df):
    return (df.withColumn("_ingestion_date", F.current_timestamp())
              .withColumn("_batch_id", F.lit(BATCH_ID)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Fichiers CSV (un fichier déjà ingéré est ignoré)

# COMMAND ----------

def ingerer_csv(nom, table):
    chemin = f"{LANDING}/{nom}"
    if not os.path.exists(chemin):
        raise FileNotFoundError(f"Déposez {nom} dans {LANDING}")
    if existe("bronze", table) and lire("bronze", table).filter(F.col("_source_file") == nom).limit(1).count() > 0:
        print(f"{nom} déjà ingéré")
        return
    # inferSchema=False : tout reste en STRING ; "NA" est conservé tel quel
    df = spark.read.option("header", True).option("inferSchema", False).option("escape", '"').csv(chemin)
    ajouter(techniques(df.withColumn("_source_file", F.lit(nom))), "bronze", table)
    print(f"{nom} -> bronze.{table}")


for n in ["flights", "weather", "airports", "planes", "airlines"]:
    ingerer_csv(f"{n}.csv", f"{n}_raw")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. API ExchangeRate (JSON brut, une ligne par exécution)

# COMMAND ----------

URL_TAUX = "https://open.er-api.com/v6/latest/EUR"
try:
    rep = requests.get(URL_TAUX, timeout=30)
    rep.raise_for_status()
    charge, source = rep.text, URL_TAUX
except requests.RequestException as e:
    print("API indisponible, lecture du fichier de secours :", e)
    with open(f"{LANDING}/exchange.json", encoding="utf-8") as f:
        charge = f.read()
    source = "exchange.json (secours)"

if not {"TND", "USD"} <= set(json.loads(charge).get("rates", {})):
    raise ValueError("Réponse ExchangeRate sans taux TND ou USD")
df = spark.createDataFrame([(charge, source)], "payload string, _source_api string")
ajouter(techniques(df), "bronze", "exchange_raw")
print("taux enregistré depuis", source)
