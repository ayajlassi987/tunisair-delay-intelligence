# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Ingestion Bronze
# MAGIC Copie brute des sources, sans correction, avec `_ingestion_date`, `_source_file` / `_source_api`, `_batch_id`.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import json
import os
import time

import requests

BATCH_ID = str(uuid.uuid4())
MAX_AEROPORTS = 60   # appels météo maximum par exécution (quota Open-Meteo)
PAUSE_S = 9          # pause entre deux appels météo
print("batch :", BATCH_ID)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Fichiers CSV (vols, aéroports)
# MAGIC Un fichier déjà ingéré est ignoré : pour recharger, déposez-le sous un autre nom et ajoutez l'appel.

# COMMAND ----------

def ingerer_csv(nom, table, attendues):
    chemin = f"{LANDING}/{nom}"
    if not os.path.exists(chemin):
        raise FileNotFoundError(f"Déposez {nom} dans {LANDING}")
    if existe("bronze", table):
        manquantes = set(attendues) - set(lire("bronze", table).columns)
        if manquantes:
            raise ValueError(f"bronze.{table} a de mauvaises colonnes (manque {manquantes}). "
                             f"Exécutez DROP TABLE {t('bronze', table)} puis relancez.")
        if lire("bronze", table).filter(F.col("_source_file") == nom).limit(1).count() > 0:
            print(f"{nom} déjà ingéré")
            return
    # inferSchema=False : tout reste en STRING, rien n'est corrigé en Bronze
    df = (spark.read.option("header", True).option("inferSchema", False)
          .option("quote", '"').option("escape", '"').option("multiLine", True).csv(chemin))
    manquantes = set(attendues) - set(df.columns)
    if manquantes:
        raise ValueError(f"{nom} n'est pas le bon fichier : colonnes {manquantes} absentes")
    df = (df.withColumn("_ingestion_date", F.current_timestamp())
          .withColumn("_source_file", F.lit(nom))
          .withColumn("_batch_id", F.lit(BATCH_ID)))
    ajouter(df, "bronze", table)
    print(f"{nom} -> bronze.{table}")


ingerer_csv("flights.csv", "flights_raw", ["DATOP", "FLTID", "DEPSTN", "ARRSTN", "STD", "STA", "STATUS", "AC"])
ingerer_csv("airports.csv", "airports_raw", ["iata_code", "latitude_deg", "longitude_deg", "iso_country"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. API ExchangeRate (taux EUR -> TND)

# COMMAND ----------

URL_TAUX = "https://open.er-api.com/v6/latest/EUR"


def ajouter_json(lignes, table, schema_str):
    df = (spark.createDataFrame(lignes, schema_str)
          .withColumn("_ingestion_date", F.current_timestamp())
          .withColumn("_batch_id", F.lit(BATCH_ID)))
    ajouter(df, "bronze", table)


try:
    rep = requests.get(URL_TAUX, timeout=30)
    rep.raise_for_status()
    charge, source = rep.text, URL_TAUX
except requests.RequestException as e:
    print("API indisponible, lecture du fichier de secours :", e)
    with open(f"{LANDING}/exchange.json", encoding="utf-8") as f:
        charge = f.read()
    source = "exchange.json (secours)"

if "TND" not in json.loads(charge).get("rates", {}):
    raise ValueError("Réponse ExchangeRate sans taux TND")
ajouter_json([(charge, source)], "exchange_raw", "payload string, _source_api string")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. API Open-Meteo (météo journalière par aéroport)
# MAGIC Réponses mises en cache dans `raw_landing/weather/`. Seuls les aéroports manquants sont appelés.
# MAGIC Si le quota est atteint, on s'arrête proprement et l'exécution suivante continue.

# COMMAND ----------

URL_METEO = "https://archive-api.open-meteo.com/v1/archive"
DOSSIER = f"{LANDING}/weather"
os.makedirs(DOSSIER, exist_ok=True)

vols = lire("bronze", "flights_raw")
bornes = vols.select(jour_valide(F.col("DATOP")).alias("d")).agg(
    F.min("d").cast("string"), F.max("d").cast("string")).first()
debut, fin = bornes[0], bornes[1]
codes = (vols.select(F.upper(F.trim("DEPSTN")).alias("iata"))
         .unionByName(vols.select(F.upper(F.trim("ARRSTN")).alias("iata")))
         .filter("iata is not null").groupBy("iata").count())
coord = (lire("bronze", "airports_raw").filter("iata_code is not null")
         .select(F.upper(F.trim("iata_code")).alias("iata"), "latitude_deg", "longitude_deg")
         .dropDuplicates(["iata"]))
aeroports = codes.join(coord, "iata").orderBy(F.desc("count")).collect()
print(len(aeroports), "aéroports, période", debut, "->", fin)

appels = 0
for a in aeroports:
    fichier = f"{DOSSIER}/{a['iata']}.json"
    if os.path.exists(fichier):
        continue
    if appels >= MAX_AEROPORTS:
        print("Limite de l'exécution atteinte, suite au prochain lancement")
        break
    try:
        rep = requests.get(URL_METEO, timeout=60, params={
            "latitude": a["latitude_deg"], "longitude": a["longitude_deg"],
            "start_date": debut, "end_date": fin, "timezone": "UTC",
            "daily": "precipitation_sum,wind_gusts_10m_max,snowfall_sum,weather_code"})
    except requests.RequestException as e:
        print("Open-Meteo inaccessible :", e)
        break
    appels += 1
    if rep.status_code == 429:
        print("Quota Open-Meteo atteint, suite au prochain lancement")
        break
    if rep.status_code != 200:
        print(a["iata"], "ignoré, code", rep.status_code)
        continue
    with open(fichier, "w", encoding="utf-8") as f:
        f.write(rep.text)
    time.sleep(PAUSE_S)

# COMMAND ----------

connus = set()
if existe("bronze", "weather_raw"):
    connus = {r[0] for r in lire("bronze", "weather_raw").select("iata").distinct().collect()}
lignes = []
for nom in sorted(os.listdir(DOSSIER)):
    if nom.endswith(".json") and nom[:-5] not in connus:
        with open(f"{DOSSIER}/{nom}", encoding="utf-8") as f:
            lignes.append((nom[:-5], f.read(), URL_METEO))
if lignes:
    ajouter_json(lignes, "weather_raw", "iata string, payload string, _source_api string")
print(len(lignes), "aéroports météo ajoutés")
if not lignes and not connus:
    raise RuntimeError("Aucune météo : lancez scripts/01_telecharger_sources.py --meteo sur votre PC "
                       "et déposez weather/*.json dans raw_landing/weather")
