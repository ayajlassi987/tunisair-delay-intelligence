# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Transformation Silver
# MAGIC Typage, dates, doublons, nulls, rejets, enrichissement (aéroports, météo, taux de change).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

brut = lire("bronze", "flights_raw")
COLS = set(brut.columns)


def col_ou_null(nom):
    return F.col(nom).cast("string") if nom in COLS else F.lit(None).cast("string")


def en_ts(c):
    # "2016-01-03 12.55.00" -> "2016-01-03 12:55:00"
    s = F.regexp_replace(F.trim(c), r"(\d{2})\.(\d{2})\.(\d{2})$", r"$1:$2:$3")
    return F.when(s.rlike(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"),
                  F.try_to_timestamp(s, F.lit("yyyy-MM-dd HH:mm:ss")))


def en_double(c):
    # évite l'erreur ANSI sur une chaîne non numérique
    return F.when(F.trim(c).rlike(r"^-?\d+(\.\d+)?$"), F.trim(c).cast("double"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Vols : nettoyage

# COMMAND ----------

vols = brut.select(
    jour_valide(F.col("DATOP")).alias("date_vol"), F.col("DATOP").alias("datop_brut"),
    F.upper(F.trim("FLTID")).alias("numero_vol"),
    F.upper(F.trim("DEPSTN")).alias("iata_dep"), F.upper(F.trim("ARRSTN")).alias("iata_arr"),
    en_ts(F.col("STD")).alias("std"), en_ts(F.col("STA")).alias("sta"),
    en_ts(col_ou_null("ATA")).alias("ata"),
    F.coalesce(F.upper(F.trim("STATUS")), F.lit("UNK")).alias("statut"),
    F.coalesce(F.upper(F.trim("AC")), F.lit("UNK")).alias("code_avion"),
    en_double(col_ou_null("target")).alias("target_min"),
    "_ingestion_date", "_source_file", "_batch_id")

# Retard : colonne target si elle existe, sinon arrivée réelle - arrivée prévue
vols = vols.withColumn("retard_min", F.coalesce(
    F.col("target_min"), (F.unix_timestamp("ata") - F.unix_timestamp("sta")) / F.lit(60.0)))

vols = vols.withColumn("motif_rejet", (
    F.when(F.col("date_vol").isNull(), "date invalide")
     .when(F.col("numero_vol").isNull(), "numero de vol manquant")
     .when(F.col("iata_dep").isNull() | F.col("iata_arr").isNull(), "aeroport manquant")))
remplacer(vols.filter("motif_rejet is not null"), "silver", "rejets")

# Dédoublonnage : une ligne par vol, la plus récemment ingérée
CLE = ["date_vol", "numero_vol", "iata_dep", "iata_arr", "std"]
w = Window.partitionBy(*CLE).orderBy(F.col("_ingestion_date").desc(), F.col("retard_min").desc_nulls_last())
propres = (vols.filter("motif_rejet is null")
           .withColumn("rn", F.row_number().over(w)).filter("rn = 1")
           .drop("rn", "motif_rejet", "datop_brut", "target_min")
           .withColumn("vol_key", F.sha2(F.concat_ws(
               "|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in CLE]), 256)))
remplacer(propres, "silver", "flights")
propres = lire("silver", "flights")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Aéroports, météo, taux de change

# COMMAND ----------

# Un même code IATA peut apparaître plusieurs fois : on garde le plus grand aéroport
wa = Window.partitionBy("iata").orderBy("priorite", "id")
aeroports = (lire("bronze", "airports_raw")
    .select(F.upper(F.trim("iata_code")).alias("iata"), "id", F.col("name").alias("nom"),
            F.col("municipality").alias("ville"), F.col("iso_country").alias("pays"),
            en_double(F.col("latitude_deg")).alias("latitude"),
            en_double(F.col("longitude_deg")).alias("longitude"),
            F.when(F.col("type") == "large_airport", 1).when(F.col("type") == "medium_airport", 2)
             .otherwise(3).alias("priorite"))
    .filter("iata is not null and iata <> ''")
    .withColumn("rn", F.row_number().over(wa)).filter("rn = 1").drop("rn", "priorite", "id")
    .withColumn("is_depart_ce261", F.col("pays").isin(PAYS_CE261)))
remplacer(aeroports, "silver", "airports")
aeroports = lire("silver", "airports")

SCHEMA_METEO = """daily struct<time:array<string>, precipitation_sum:array<double>,
    wind_gusts_10m_max:array<double>, snowfall_sum:array<double>>"""
meteo = (lire("bronze", "weather_raw").dropDuplicates(["iata"])
    .withColumn("d", F.from_json("payload", SCHEMA_METEO)["daily"])
    .select("iata", "d.*")
    .select("iata", F.explode(F.arrays_zip("time", "precipitation_sum", "wind_gusts_10m_max", "snowfall_sum")).alias("x"))
    .select("iata", F.to_date("x.time").alias("jour"), F.col("x.precipitation_sum").alias("pluie_mm"),
            F.col("x.wind_gusts_10m_max").alias("rafales_kmh"), F.col("x.snowfall_sum").alias("neige_cm")))
# La météo manquante reste NULL : 0 voudrait dire "pas de pluie"
remplacer(meteo, "silver", "weather")
meteo = lire("silver", "weather")

taux = (lire("bronze", "exchange_raw")
    .select(F.get_json_object("payload", "$.rates.TND").cast("double").alias("taux_eur_tnd"),
            F.to_date("_ingestion_date").alias("jour_taux"), "_ingestion_date")
    .filter("taux_eur_tnd > 0"))
remplacer(taux, "silver", "exchange_rate")
ligne_taux = lire("silver", "exchange_rate").orderBy(F.desc("_ingestion_date")).first()
if ligne_taux is None:
    raise ValueError("Aucun taux EUR/TND disponible")
TAUX = float(ligne_taux["taux_eur_tnd"])
print("Taux EUR->TND :", TAUX)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Enrichissement

# COMMAND ----------

def prefixe(df, p):
    return df.select([F.col(c).alias(f"{p}_{c}") for c in df.columns])


e = (propres
     .join(prefixe(aeroports, "dep"), F.col("iata_dep") == F.col("dep_iata"), "left")
     .join(prefixe(aeroports, "arr"), F.col("iata_arr") == F.col("arr_iata"), "left")
     .join(prefixe(meteo, "mdep"), (F.col("iata_dep") == F.col("mdep_iata")) & (F.col("date_vol") == F.col("mdep_jour")), "left")
     .join(prefixe(meteo, "marr"), (F.col("iata_arr") == F.col("marr_iata")) & (F.col("date_vol") == F.col("marr_jour")), "left"))

# Distance à vol d'oiseau (Haversine), en km
dlat = F.radians(F.col("arr_latitude") - F.col("dep_latitude"))
dlon = F.radians(F.col("arr_longitude") - F.col("dep_longitude"))
h = (F.pow(F.sin(dlat / 2), 2)
     + F.cos(F.radians("dep_latitude")) * F.cos(F.radians("arr_latitude")) * F.pow(F.sin(dlon / 2), 2))
e = e.withColumn("distance_km", F.round(F.lit(2 * 6371.0) * F.asin(F.sqrt(F.least(h, F.lit(1.0)))), 1))

# On retient la plus mauvaise météo entre départ et arrivée (greatest ignore les NULL)
for c in ["pluie_mm", "rafales_kmh", "neige_cm"]:
    e = e.withColumn(c, F.greatest(F.col(f"mdep_{c}"), F.col(f"marr_{c}")))
e = e.withColumn("is_meteo_connue", F.col("rafales_kmh").isNotNull() | F.col("pluie_mm").isNotNull())
mauvaise = ((F.coalesce(F.col("rafales_kmh"), F.lit(0.0)) >= SEUIL_RAFALES_KMH)
            | (F.coalesce(F.col("pluie_mm"), F.lit(0.0)) >= SEUIL_PLUIE_MM)
            | (F.coalesce(F.col("neige_cm"), F.lit(0.0)) >= SEUIL_NEIGE_CM))
e = e.withColumn("is_meteo_defavorable", F.when(F.col("is_meteo_connue"), mauvaise))  # NULL si inconnue

# "TU 32AIMN" -> type 32A -> nombre de sièges
e = e.withColumn("type_avion", F.regexp_extract("code_avion", r"\s([0-9A-Z]{3})", 1))
sieges = F.lit(SIEGES_DEFAUT)
for ty, n in SIEGES_PAR_TYPE.items():
    sieges = F.when(F.col("type_avion") == ty, F.lit(n)).otherwise(sieges)
e = e.withColumn("sieges_estimes", sieges)

eligible = (F.col("dep_is_depart_ce261") & (F.col("retard_min") >= SEUIL_CE261_MIN)
            & ~F.col("statut").isin(STATUTS_EXCLUS) & F.col("distance_km").isNotNull())
e = (e.withColumn("pax_estimes", F.floor(F.col("sieges_estimes") * F.lit(TAUX_REMPLISSAGE)).cast("int"))
      .withColumn("is_ce261", F.coalesce(eligible, F.lit(False)))
      .withColumn("bareme_eur", F.when(F.col("distance_km") <= 1500, 250.0)
                                 .when(F.col("distance_km") <= 3500, 400.0)
                                 .when(F.col("distance_km").isNotNull(), 600.0))
      .withColumn("cout_ce261_eur", F.when(F.col("is_ce261"), F.col("bareme_eur") * F.col("pax_estimes")))
      .withColumn("taux_eur_tnd", F.lit(TAUX))
      .withColumn("cout_ce261_tnd", F.round(F.col("cout_ce261_eur") * F.col("taux_eur_tnd"), 2))
      # Consigne : montants manquants -> 0.0
      .fillna(0.0, subset=["cout_ce261_eur", "cout_ce261_tnd"]))

remplacer(e.select(
    "vol_key", "date_vol", "numero_vol", "iata_dep", "iata_arr", "std", "sta", "statut", "code_avion",
    "type_avion", "sieges_estimes", "retard_min", "distance_km", "pluie_mm", "rafales_kmh", "neige_cm",
    "is_meteo_connue", "is_meteo_defavorable", "is_ce261", "pax_estimes", "cout_ce261_eur",
    "taux_eur_tnd", "cout_ce261_tnd"), "silver", "flights_enriched")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Journal de qualité (chiffres à reprendre dans le rapport)

# COMMAND ----------

ef = lire("silver", "flights_enriched")
n_brut, n_rej, n_ok = brut.count(), lire("silver", "rejets").count(), ef.count()
journal = spark.createDataFrame([
    ("lignes bronze", n_brut), ("lignes rejetees", n_rej),
    ("doublons supprimes", n_brut - n_rej - n_ok), ("lignes silver", n_ok),
    ("retard inconnu", ef.filter("retard_min is null").count()),
    ("meteo inconnue", ef.filter("not is_meteo_connue").count()),
    ("distance inconnue", ef.filter("distance_km is null").count()),
    ("vols CE261", ef.filter("is_ce261").count())], "controle string, valeur long")
remplacer(journal.withColumn("calcule_le", F.current_timestamp()), "silver", "qualite_log")
lire("silver", "qualite_log").show(truncate=False)
if n_ok < 1000:
    raise ValueError(f"Table de faits trop petite : {n_ok} lignes (minimum 1000)")
