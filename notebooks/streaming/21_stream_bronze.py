# Databricks notebook source
# MAGIC %md
# MAGIC # 21 - Stream Bronze : Auto Loader
# MAGIC Lit les nouveaux fichiers JSON de `raw_landing/stream/events/` et les ajoute à `bronze.flight_events_raw`.
# MAGIC Déclencheur `availableNow` : traite tout ce qui est arrivé depuis la dernière exécution, puis s'arrête
# MAGIC (seul déclencheur accepté sur le calcul serverless).

# COMMAND ----------

# MAGIC %run ../00_config

# COMMAND ----------

SOURCE_FLUX = f"{LANDING}/stream/events"
CHECKPOINTS = f"{LANDING}/_checkpoints"
RUN_ID = str(uuid.uuid4())

# Schéma imposé : une valeur au mauvais type part dans _rescued_data au lieu de casser le flux
SCHEMA_EVENEMENT = """event_id string, emis_le string, datop string, fltid string, depstn string,
    arrstn string, std string, statut string, ac string, retard_min double, heure_evenement string"""


def colonnes_techniques(df):
    return (df.withColumn("_ingestion_date", F.current_timestamp())
              .withColumn("_source_file", F.col("_metadata.file_path"))
              .withColumn("_batch_id", F.lit(RUN_ID)))

# COMMAND ----------

if "SANS_EXECUTION" not in globals():
    flux = (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("rescuedDataColumn", "_rescued_data")
            .option("cloudFiles.maxFilesPerTrigger", 5)   # plusieurs micro-lots, visibles dans l'historique
            .schema(SCHEMA_EVENEMENT)
            .load(SOURCE_FLUX))
    requete = (colonnes_techniques(flux).writeStream
               .option("checkpointLocation", f"{CHECKPOINTS}/stream_bronze")
               .trigger(availableNow=True)
               .toTable(t("bronze", "flight_events_raw")))
    requete.awaitTermination()
    print("Bronze flux :", lire("bronze", "flight_events_raw").count(), "événements au total")
