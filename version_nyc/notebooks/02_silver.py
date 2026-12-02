# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Transformation Silver
# MAGIC Typage, dates, doublons, nulls, rejets, enrichissement (avions, météo, taux de change).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

def nombre(c):
    # "NA" ou texte non numérique -> NULL, sans erreur ANSI
    s = F.trim(F.col(c))
    return F.when(s.rlike(r"^-?\d+(\.\d+)?([eE][-+]?\d+)?$"), s.cast("double"))


def code(c):
    s = F.upper(F.trim(F.col(c)))
    return F.when((s != "") & (s != "NA"), s)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Vols : nettoyage, rejets, doublons

# COMMAND ----------

brut = lire("bronze", "flights_raw")
date_txt = F.concat_ws("-", "year", F.lpad("month", 2, "0"), F.lpad("day", 2, "0"))  # DateKey STRING
vols = brut.select(
    F.try_to_timestamp(date_txt, F.lit("yyyy-MM-dd")).cast("date").alias("date_vol"),
    date_txt.alias("date_brute"),
    code("carrier").alias("compagnie"), F.trim("flight").alias("numero_vol"), code("tailnum").alias("tailnum"),
    code("origin").alias("origine"), code("dest").alias("destination"),
    nombre("sched_dep_time").cast("int").alias("heure_prevue"),
    F.floor(nombre("sched_dep_time") / 100).cast("int").alias("heure"),
    nombre("dep_time").isNull().alias("is_annule"),
    nombre("dep_delay").alias("retard_depart_min"), nombre("arr_delay").alias("retard_arrivee_min"),
    nombre("distance").alias("distance_miles"), F.trim("time_hour").alias("time_hour"),
    "_ingestion_date", "_source_file", "_batch_id")

vols = vols.withColumn("motif_rejet",
    F.when(F.col("date_vol").isNull(), "date invalide")
     .when(F.col("origine").isNull() | F.col("destination").isNull(), "aeroport manquant")
     .when(F.col("compagnie").isNull() | F.col("numero_vol").isNull(), "vol sans identifiant"))
remplacer(vols.filter("motif_rejet is not null"), "silver", "rejets")

CLE = ["date_vol", "compagnie", "numero_vol", "origine", "destination", "heure_prevue"]
w = Window.partitionBy(*CLE).orderBy(F.col("_ingestion_date").desc())
propres = (vols.filter("motif_rejet is null")
           .withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn", "motif_rejet", "date_brute")
           .withColumn("vol_key", F.sha2(F.concat_ws(
               "|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in CLE]), 256)))
remplacer(propres, "silver", "flights")
propres = lire("silver", "flights")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Référentiels, météo, taux

# COMMAND ----------

remplacer(lire("bronze", "airlines_raw").select(code("carrier").alias("compagnie"), F.trim("name").alias("nom"))
          .dropDuplicates(["compagnie"]), "silver", "airlines")
remplacer(lire("bronze", "airports_raw").select(
    code("faa").alias("aeroport"), F.trim("name").alias("nom"), nombre("lat").alias("latitude"),
    nombre("lon").alias("longitude")).dropDuplicates(["aeroport"]), "silver", "airports")
remplacer(lire("bronze", "planes_raw").select(
    code("tailnum").alias("tailnum"), F.trim("manufacturer").alias("constructeur"), F.trim("model").alias("modele"),
    nombre("year").cast("int").alias("annee_construction"), nombre("seats").cast("int").alias("sieges"))
    .dropDuplicates(["tailnum"]), "silver", "planes")

# Les mesures manquantes restent NULL : 0 voudrait dire "pas de vent"
remplacer(lire("bronze", "weather_raw").select(
    code("origin").alias("m_origine"), F.trim("time_hour").alias("m_time_hour"),
    nombre("visib").alias("visibilite_miles"), nombre("wind_gust").alias("rafale_mph"),
    nombre("precip").alias("pluie_pouce"), nombre("temp").alias("temperature_f"))
    .dropDuplicates(["m_origine", "m_time_hour"]), "silver", "weather")

# L'API donne EUR->USD et EUR->TND ; on en déduit USD->TND
taux = (lire("bronze", "exchange_raw").select(
    (F.get_json_object("payload", "$.rates.TND").cast("double")
     / F.get_json_object("payload", "$.rates.USD").cast("double")).alias("taux_usd_tnd"),
    F.get_json_object("payload", "$.time_last_update_utc").alias("date_taux"), "_ingestion_date")
    .filter("taux_usd_tnd > 0"))
remplacer(taux, "silver", "exchange_rate")
ligne = lire("silver", "exchange_rate").orderBy(F.desc("_ingestion_date")).first()
if ligne is None:
    raise ValueError("Aucun taux USD/TND disponible")
TAUX = float(ligne["taux_usd_tnd"])
print("Taux USD->TND :", TAUX)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Enrichissement et coût

# COMMAND ----------

meteo = lire("silver", "weather")
avions = lire("silver", "planes").select(F.col("tailnum").alias("p_tailnum"), "sieges")
e = (propres
     .join(meteo, (F.col("origine") == F.col("m_origine")) & (F.col("time_hour") == F.col("m_time_hour")), "left")
     .join(avions, F.col("tailnum") == F.col("p_tailnum"), "left"))

mauvaise = ((F.coalesce(F.col("visibilite_miles"), F.lit(10.0)) < SEUIL_VISIB_MILES)
            | (F.coalesce(F.col("rafale_mph"), F.lit(0.0)) >= SEUIL_RAFALE_MPH)
            | (F.coalesce(F.col("pluie_pouce"), F.lit(0.0)) >= SEUIL_PLUIE_POUCE))
e = (e.withColumn("is_meteo_connue", F.col("m_origine").isNotNull())
      .withColumn("is_meteo_defavorable", F.when(F.col("is_meteo_connue"), mauvaise))
      .withColumn("is_sieges_connus", F.col("sieges").isNotNull())
      .withColumn("pax_estimes", F.floor(F.coalesce(F.col("sieges"), F.lit(SIEGES_DEFAUT)) * TAUX_REMPLISSAGE).cast("int"))
      .withColumn("retard_positif_min", F.greatest(F.col("retard_arrivee_min"), F.lit(0.0))
                  * F.when(F.col("retard_arrivee_min").isNotNull(), F.lit(1.0)))
      .withColumn("cout_retard_usd", F.round(F.col("retard_positif_min") / 60 * F.col("pax_estimes") * VALEUR_HEURE_USD, 2))
      .withColumn("taux_usd_tnd", F.lit(TAUX))
      .withColumn("cout_retard_tnd", F.round(F.col("cout_retard_usd") * F.col("taux_usd_tnd"), 2))
      # Consigne : montants manquants -> 0.0 (le retard, lui, reste NULL)
      .fillna(0.0, subset=["cout_retard_usd", "cout_retard_tnd"]))

remplacer(e.select(
    "vol_key", "date_vol", "heure", "compagnie", "numero_vol", "tailnum", "origine", "destination", "is_annule",
    "retard_depart_min", "retard_arrivee_min", "distance_miles", "visibilite_miles", "rafale_mph", "pluie_pouce",
    "is_meteo_connue", "is_meteo_defavorable", "is_sieges_connus", "pax_estimes", "cout_retard_usd",
    "taux_usd_tnd", "cout_retard_tnd"), "silver", "flights_enriched")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Journal de qualité (chiffres à reprendre dans le rapport)

# COMMAND ----------

ef = lire("silver", "flights_enriched")
n_brut, n_rej, n_ok = brut.count(), lire("silver", "rejets").count(), ef.count()
journal = spark.createDataFrame([
    ("lignes bronze", n_brut), ("lignes rejetees", n_rej), ("doublons supprimes", n_brut - n_rej - n_ok),
    ("lignes silver", n_ok), ("vols annules", ef.filter("is_annule").count()),
    ("retard arrivee inconnu", ef.filter("retard_arrivee_min is null").count()),
    ("meteo inconnue", ef.filter("not is_meteo_connue").count()),
    ("sieges inconnus", ef.filter("not is_sieges_connus").count())], "controle string, valeur long")
remplacer(journal.withColumn("calcule_le", F.current_timestamp()), "silver", "qualite_log")
lire("silver", "qualite_log").show(truncate=False)
if n_ok < 1000:
    raise ValueError(f"Table de faits trop petite : {n_ok} lignes (minimum 1000)")
