# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Configuration commune
# MAGIC Appelé par les autres notebooks avec `%run ./00_config`. Ce n'est pas une tâche du workflow.

# COMMAND ----------

import uuid
from pyspark.sql import functions as F, Window

# Le seul endroit où changer le numéro de groupe (minuscules, chiffres et _ uniquement)
dbutils.widgets.text("catalog", "tp_decisionnel_dbx_groupe_02")
CATALOG = dbutils.widgets.get("catalog")
LANDING = f"/Volumes/{CATALOG}/bronze/raw_landing"

# Hypothèses métier (à citer dans le rapport)
TAUX_REMPLISSAGE = 0.75   # part des sièges occupés
SIEGES_DEFAUT = 150       # appareil inconnu
# Ordres de grandeur par famille d'avion (hypothèses, pas la configuration réelle de Tunisair)
SIEGES_PAR_TYPE = {"31A": 144, "31B": 144, "319": 144, "32A": 162, "320": 162, "332": 266,
                   "343": 295, "345": 295, "733": 148, "734": 168, "736": 126, "738": 189,
                   "AT7": 70, "CR9": 90, "M87": 130}
SEUIL_RAFALES_KMH, SEUIL_PLUIE_MM, SEUIL_NEIGE_CM = 60.0, 20.0, 1.0
SEUIL_CE261_MIN = 180

# Départs couverts par le CE 261 sur 2016-2018 : UE (dont Royaume-Uni), Islande, Norvège, Suisse
PAYS_CE261 = ["AT", "BE", "BG", "CY", "CZ", "DE", "DK", "EE", "ES", "FI", "FR", "GB", "GR", "HR",
              "HU", "IE", "IT", "LT", "LU", "LV", "MT", "NL", "PL", "PT", "RO", "SE", "SI", "SK",
              "IS", "NO", "CH"]
# Statuts exclus du calcul d'indemnité (vols non opérés) : A CONFIRMER sur vos données
STATUTS_EXCLUS = ["DEL", "SCH"]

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


def jour_valide(c):
    """Texte AAAA-MM-JJ... ou JJ/MM/AAAA -> DATE ; NULL si la date n'existe pas."""
    s = F.trim(c)
    return F.coalesce(
        F.when(s.rlike(r"^\d{4}-\d{2}-\d{2}"),
               F.try_to_timestamp(F.substring(s, 1, 10), F.lit("yyyy-MM-dd"))),
        F.when(s.rlike(r"^\d{2}/\d{2}/\d{4}$"),
               F.try_to_timestamp(s, F.lit("dd/MM/yyyy"))),
    ).cast("date")
