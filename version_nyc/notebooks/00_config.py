# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Configuration commune
# MAGIC Appelé par les autres notebooks avec `%run ./00_config`. Ce n'est pas une tâche du workflow.

# COMMAND ----------

import uuid
from pyspark.sql import functions as F, Window

# Le seul endroit où changer le numéro de groupe (minuscules, chiffres et _ uniquement)
dbutils.widgets.text("catalog", "tp_decisionnel_dbx_groupe_xx")
CATALOG = dbutils.widgets.get("catalog")
LANDING = f"/Volumes/{CATALOG}/bronze/raw_landing"

# Hypothèses métier (à citer et à justifier dans le rapport)
TAUX_REMPLISSAGE = 0.80    # part des sièges occupés
VALEUR_HEURE_USD = 47.0    # valeur d'une heure de passager, hypothèse
SIEGES_DEFAUT = 150        # avion absent de planes.csv
SEUIL_VISIB_MILES, SEUIL_RAFALE_MPH, SEUIL_PLUIE_POUCE = 3.0, 35.0, 0.1

# COMMAND ----------

def t(schema, table):
    return f"{CATALOG}.{schema}.{table}"


def lire(schema, table):
    return spark.table(t(schema, table))


def existe(schema, table):
    return spark.catalog.tableExists(t(schema, table))


def ajouter(df, schema, table):
    """Ajout (append) : utilisé en Bronze."""
    df.write.format("delta").mode("append").saveAsTable(t(schema, table))


def remplacer(df, schema, table):
    """Remplacement complet : utilisé en Silver (recalculable depuis Bronze)."""
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(t(schema, table)))


def fusionner(df, schema, table, cle):
    """MERGE : utilisé en Gold. Relancer ne crée pas de doublons."""
    cible = t(schema, table)
    if not existe(schema, table):
        df.limit(0).write.format("delta").saveAsTable(cible)
    df.createOrReplaceTempView("src_merge")
    spark.sql(f"""
        MERGE INTO {cible} c USING src_merge s ON c.{cle} = s.{cle}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE THEN DELETE""")
