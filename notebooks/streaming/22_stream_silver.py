# Databricks notebook source
# MAGIC %md
# MAGIC # 22 - Stream Silver : nettoyage, déduplication avec watermark, enrichissement
# MAGIC Lecture **en flux** de `bronze.flight_events_raw`, écriture en ajout dans `silver.flight_events`.

# COMMAND ----------

# MAGIC %run ../00_config

# COMMAND ----------

CHECKPOINTS = f"{LANDING}/_checkpoints"
WATERMARK = "2 hours"   # un événement plus vieux de 2 h que le plus récent vu est ignoré


def nettoyer(df):
    """Typage et normalisation d'un lot d'événements bruts (fonctionne en flux comme en lot)."""
    sta_ts = F.to_timestamp("heure_evenement", "yyyy-MM-dd'T'HH:mm:ss")
    return df.select(
        "event_id",
        F.to_timestamp("emis_le", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("emis_le"),
        sta_ts.alias("event_time"),
        jour_valide(F.col("datop")).alias("date_vol"),
        F.upper(F.trim("fltid")).alias("numero_vol"),
        F.upper(F.trim("depstn")).alias("iata_dep"), F.upper(F.trim("arrstn")).alias("iata_arr"),
        F.coalesce(F.upper(F.trim("statut")), F.lit("UNK")).alias("statut"),
        F.coalesce(F.upper(F.trim("ac")), F.lit("UNK")).alias("code_avion"),
        F.col("retard_min"),
        F.col("_rescued_data").isNotNull().alias("is_valeur_rejetee"),
        "_ingestion_date", "_source_file", "_batch_id"
    ).withColumn("latence_s", F.unix_timestamp("_ingestion_date") - F.unix_timestamp("emis_le"))


def enrichir(df, aeroports, taux):
    """Jointure flux-statique avec les aéroports + règle CE 261 (mêmes hypothèses que le pipeline batch)."""
    a = aeroports.select("iata", "pays", "latitude", "longitude", "is_depart_ce261")
    dep = a.select([F.col(c).alias(f"dep_{c}") for c in a.columns])
    arr = a.select([F.col(c).alias(f"arr_{c}") for c in a.columns])
    e = (df.join(F.broadcast(dep), F.col("iata_dep") == F.col("dep_iata"), "left")
           .join(F.broadcast(arr), F.col("iata_arr") == F.col("arr_iata"), "left"))
    dlat = F.radians(F.col("arr_latitude") - F.col("dep_latitude"))
    dlon = F.radians(F.col("arr_longitude") - F.col("dep_longitude"))
    h = (F.pow(F.sin(dlat / 2), 2)
         + F.cos(F.radians("dep_latitude")) * F.cos(F.radians("arr_latitude")) * F.pow(F.sin(dlon / 2), 2))
    e = e.withColumn("distance_km", F.round(F.lit(2 * 6371.0) * F.asin(F.sqrt(F.least(h, F.lit(1.0)))), 1))
    sieges = F.lit(SIEGES_DEFAUT)
    for ty, n in SIEGES_PAR_TYPE.items():
        sieges = F.when(F.regexp_extract("code_avion", r"\s([0-9A-Z]{3})", 1) == ty, F.lit(n)).otherwise(sieges)
    eligible = (F.col("dep_is_depart_ce261") & (F.col("retard_min") >= SEUIL_CE261_MIN)
                & ~F.col("statut").isin(STATUTS_EXCLUS) & F.col("distance_km").isNotNull())
    bareme = (F.when(F.col("distance_km") <= 1500, 250.0).when(F.col("distance_km") <= 3500, 400.0)
               .when(F.col("distance_km").isNotNull(), 600.0))
    pax = F.floor(sieges * F.lit(TAUX_REMPLISSAGE))
    return (e.withColumn("is_ce261", F.coalesce(eligible, F.lit(False)))
             .withColumn("cout_ce261_eur", F.when(F.col("is_ce261"), bareme * pax))
             .withColumn("taux_eur_tnd", F.lit(taux))
             .withColumn("cout_ce261_tnd", F.round(F.col("cout_ce261_eur") * F.lit(taux), 2))
             .fillna(0.0, subset=["cout_ce261_eur", "cout_ce261_tnd"])
             .select("event_id", "event_time", "emis_le", "date_vol", "numero_vol", "iata_dep", "iata_arr",
                     "statut", "code_avion", "retard_min", "is_valeur_rejetee", "distance_km", "is_ce261",
                     "cout_ce261_eur", "taux_eur_tnd", "cout_ce261_tnd", "latence_s",
                     "_ingestion_date", "_source_file", "_batch_id"))

# COMMAND ----------

if "SANS_EXECUTION" not in globals():
    aeroports = lire("silver", "airports")
    ligne = lire("silver", "exchange_rate").orderBy(F.desc("_ingestion_date")).first()
    if ligne is None:
        raise ValueError("Lancez d'abord le pipeline batch (silver.exchange_rate est vide)")
    flux = (spark.readStream.table(t("bronze", "flight_events_raw"))
            .transform(nettoyer)
            .filter("event_id is not null and event_time is not null")
            .withWatermark("event_time", WATERMARK)
            .dropDuplicatesWithinWatermark(["event_id"]))
    requete = (enrichir(flux, aeroports, float(ligne["taux_eur_tnd"])).writeStream
               .option("checkpointLocation", f"{CHECKPOINTS}/stream_silver")
               .trigger(availableNow=True)
               .toTable(t("silver", "flight_events")))
    requete.awaitTermination()
    print("Silver flux :", lire("silver", "flight_events").count(), "événements uniques")
