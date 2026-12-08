# Databricks notebook source
# MAGIC %md
# MAGIC # 23 - Gold temps réel : indicateurs par heure et alertes CE 261
# MAGIC Recalcule les indicateurs à partir de `silver.flight_events` (petit volume : recalcul complet = toujours juste)
# MAGIC et ajoute les nouvelles alertes sans doublon (`MERGE`).

# COMMAND ----------

# MAGIC %run ../00_config

# COMMAND ----------

def kpi_par_heure(ev):
    """Indicateurs par aéroport de départ et par fenêtre d'une heure (heure de l'événement)."""
    return (ev.groupBy(F.window("event_time", "1 hour").alias("w"), F.col("iata_dep").alias("aeroport_dep_key"))
              .agg(F.count("*").alias("nb_vols"),
                   F.round(F.avg("retard_min"), 1).alias("retard_moyen_min"),
                   F.sum(F.when(F.col("retard_min") > 15, 1).otherwise(0)).alias("nb_retards_15"),
                   F.sum(F.col("is_ce261").cast("int")).alias("nb_ce261"),
                   F.round(F.sum("cout_ce261_tnd"), 2).alias("exposition_tnd"),
                   F.round(F.avg("latence_s"), 1).alias("latence_moyenne_s"))
              .select(F.col("w.start").alias("debut_fenetre"), F.col("w.end").alias("fin_fenetre"),
                      F.to_date("w.start").alias("date_key"), "aeroport_dep_key", "nb_vols", "retard_moyen_min",
                      "nb_retards_15", "nb_ce261", "exposition_tnd", "latence_moyenne_s")
              .withColumn("maj_le", F.current_timestamp()))


def alertes(ev):
    return (ev.filter("is_ce261")
              .select("event_id", "event_time", F.col("date_vol").alias("date_key"), "numero_vol",
                      F.col("iata_dep").alias("aeroport_dep_key"), F.col("iata_arr").alias("aeroport_arr_key"),
                      "retard_min", "distance_km", "cout_ce261_tnd", "_ingestion_date"))

# COMMAND ----------

if "SANS_EXECUTION" not in globals():
    ev = lire("silver", "flight_events")
    remplacer(kpi_par_heure(ev), "gold", "live_kpi_heure")

    nouvelles = alertes(ev)
    cible = t("gold", "live_alertes_ce261")
    if not existe("gold", "live_alertes_ce261"):
        nouvelles.limit(0).write.format("delta").saveAsTable(cible)
    nouvelles.createOrReplaceTempView("src_alertes")
    spark.sql(f"""MERGE INTO {cible} c USING src_alertes s ON c.event_id = s.event_id
                  WHEN NOT MATCHED THEN INSERT *""")

    # Suivi du flux : chiffres pour le rapport et le tableau de bord
    b, s = lire("bronze", "flight_events_raw"), lire("silver", "flight_events")
    suivi = spark.createDataFrame([
        ("evenements recus (bronze)", b.count()),
        ("fichiers recus", b.select("_source_file").distinct().count()),
        ("valeurs illisibles (_rescued_data)", b.filter("_rescued_data is not null").count()),
        ("evenements uniques (silver)", s.count()),
        ("doublons ou retards hors watermark ecartes", b.count() - s.count()),
        ("alertes CE261", lire("gold", "live_alertes_ce261").count())], "controle string, valeur long")
    remplacer(suivi.withColumn("calcule_le", F.current_timestamp()), "gold", "live_suivi_flux")
    lire("gold", "live_suivi_flux").show(truncate=False)
