# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Aggregation Gold
# MAGIC Schéma en étoile : 4 dimensions + `fact_vols`.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

e = lire("silver", "flights_enriched")

# dim_date : calendrier continu, de la première à la dernière date de vol
d = (e.agg(F.min("date_vol").alias("a"), F.max("date_vol").alias("b"))
      .select(F.explode(F.sequence("a", "b")).alias("date_key")))
m = F.month("date_key")
dim_date = d.select(
    "date_key", F.year("date_key").alias("annee"), F.quarter("date_key").alias("trimestre"),
    m.alias("mois"), F.date_format("date_key", "yyyy-MM").alias("annee_mois"),
    F.dayofmonth("date_key").alias("jour"), F.dayofweek("date_key").alias("jour_semaine"),
    F.dayofweek("date_key").isin(1, 7).alias("is_weekend"),
    F.when(m.isin(12, 1, 2), "Hiver").when(m.isin(3, 4, 5), "Printemps")
     .when(m.isin(6, 7, 8), "Ete").otherwise("Automne").alias("saison"))
fusionner(dim_date, "gold", "dim_date", "date_key")

# COMMAND ----------

# dim_aeroport : uniquement les aéroports desservis ; les codes inconnus sont gardés
codes = e.select(F.col("iata_dep").alias("aeroport_key")).union(e.select("iata_arr")).distinct()
dim_aeroport = (codes.join(lire("silver", "airports"), F.col("aeroport_key") == F.col("iata"), "left")
    .select("aeroport_key", F.coalesce(F.col("nom"), F.lit("Inconnu")).alias("nom"),
            F.coalesce(F.col("ville"), F.lit("Inconnue")).alias("ville"),
            F.coalesce(F.col("pays"), F.lit("UNK")).alias("pays"), "latitude", "longitude",
            F.coalesce(F.col("is_depart_ce261"), F.lit(False)).alias("is_depart_ce261")))
fusionner(dim_aeroport, "gold", "dim_aeroport", "aeroport_key")

dim_avion = e.groupBy(F.col("code_avion").alias("avion_key")).agg(
    F.max("type_avion").alias("type_avion"), F.max("sieges_estimes").alias("sieges_estimes"))
fusionner(dim_avion, "gold", "dim_avion", "avion_key")

# Libellés déduits des codes : A CONFIRMER, Zindi ne les documente pas
s = F.col("statut_key")
dim_statut = e.select(F.col("statut").alias("statut_key")).distinct().withColumn(
    "libelle", F.when(s == "ATA", "Arrive").when(s == "DEP", "Parti").when(s == "SCH", "Programme")
                .when(s == "DEL", "Supprime").when(s == "RTR", "Retour").otherwise("Inconnu"))
fusionner(dim_statut, "gold", "dim_statut", "statut_key")

# COMMAND ----------

fact = e.select(
    "vol_key", F.col("date_vol").alias("date_key"), F.col("iata_dep").alias("aeroport_dep_key"),
    F.col("iata_arr").alias("aeroport_arr_key"), F.col("code_avion").alias("avion_key"),
    F.col("statut").alias("statut_key"), "numero_vol", "retard_min", "distance_km", "pluie_mm",
    "rafales_kmh", "neige_cm", "is_meteo_connue", "is_meteo_defavorable", "is_ce261", "pax_estimes",
    "cout_ce261_eur", "taux_eur_tnd", "cout_ce261_tnd")
fusionner(fact, "gold", "fact_vols", "vol_key")

# COMMAND ----------

# Contrôles : aucune clé orpheline, aucun doublon
f = lire("gold", "fact_vols")
for cle, dim, cle_dim in [("date_key", "dim_date", "date_key"),
                          ("aeroport_dep_key", "dim_aeroport", "aeroport_key"),
                          ("aeroport_arr_key", "dim_aeroport", "aeroport_key"),
                          ("avion_key", "dim_avion", "avion_key"),
                          ("statut_key", "dim_statut", "statut_key")]:
    k = lire("gold", dim).select(F.col(cle_dim).alias("_k"))
    orphelins = f.join(k, F.col(cle) == F.col("_k"), "left_anti").count()
    if orphelins:
        raise ValueError(f"{orphelins} lignes orphelines sur {cle}")
if f.count() != f.select("vol_key").distinct().count():
    raise ValueError("Doublons dans fact_vols")
print("Contrôles OK :", f.count(), "vols")

# COMMAND ----------

# Optimisation, puis deux vues : Power BI a besoin d'un aéroport de départ ET d'un aéroport d'arrivée
spark.sql(f"OPTIMIZE {t('gold', 'fact_vols')} ZORDER BY (date_key, aeroport_dep_key)")
for suffixe in ["depart", "arrivee"]:
    spark.sql(f"CREATE OR REPLACE VIEW {t('gold', 'v_dim_aeroport_' + suffixe)} "
              f"AS SELECT * FROM {t('gold', 'dim_aeroport')}")
