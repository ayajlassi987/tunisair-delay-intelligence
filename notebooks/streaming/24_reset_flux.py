# Databricks notebook source
# MAGIC %md
# MAGIC # 24 - Réinitialiser la partie streaming
# MAGIC Supprime **uniquement** les tables, fichiers et checkpoints du flux, pour rejouer une démonstration propre.
# MAGIC Le pipeline batch (vols, aéroports, météo, étoile Gold) n'est pas touché.
# MAGIC Écrivez `OUI` dans le champ `confirmer` puis exécutez.

# COMMAND ----------

# MAGIC %run ../00_config

# COMMAND ----------

dbutils.widgets.text("confirmer", "non")
if dbutils.widgets.get("confirmer").strip().upper() != "OUI":
    raise ValueError("Rien n'a été supprimé : écrivez OUI dans le champ 'confirmer' pour réinitialiser le flux.")

for schema, table in [("bronze", "flight_events_raw"), ("silver", "flight_events"), ("gold", "live_kpi_heure"),
                      ("gold", "live_alertes_ce261"), ("gold", "live_suivi_flux")]:
    spark.sql(f"DROP TABLE IF EXISTS {t(schema, table)}")
    print("supprimée :", t(schema, table))

for dossier in [f"{LANDING}/stream/events", f"{LANDING}/_checkpoints"]:
    dbutils.fs.rm(dossier, recurse=True)
    print("vidé :", dossier)
dbutils.widgets.text("confirmer", "non")
