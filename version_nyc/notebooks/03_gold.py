# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Aggregation Gold
# MAGIC Schéma en étoile : 4 dimensions + `fact_vols`.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

e = lire("silver", "flights_enriched")

d = (e.agg(F.min("date_vol").alias("a"), F.max("date_vol").alias("b"))
      .select(F.explode(F.sequence("a", "b")).alias("date_key")))
m = F.month("date_key")
fusionner(d.select(
    "date_key", F.year("date_key").alias("annee"), F.quarter("date_key").alias("trimestre"), m.alias("mois"),
    F.date_format("date_key", "yyyy-MM").alias("annee_mois"), F.dayofmonth("date_key").alias("jour"),
    F.dayofweek("date_key").alias("jour_semaine"), F.dayofweek("date_key").isin(1, 7).alias("is_weekend"),
    F.when(m.isin(12, 1, 2), "Hiver").when(m.isin(3, 4, 5), "Printemps")
     .when(m.isin(6, 7, 8), "Ete").otherwise("Automne").alias("saison")), "gold", "dim_date", "date_key")

# COMMAND ----------

# Les codes absents des référentiels sont gardés ("Inconnu") pour ne perdre aucun vol
fusionner(e.select("compagnie").distinct().join(lire("silver", "airlines"), "compagnie", "left")
    .select(F.col("compagnie").alias("compagnie_key"), F.coalesce(F.col("nom"), F.lit("Inconnu")).alias("nom")),
    "gold", "dim_compagnie", "compagnie_key")

codes = e.select(F.col("origine").alias("aeroport")).union(e.select("destination")).distinct()
fusionner(codes.join(lire("silver", "airports"), "aeroport", "left")
    .select(F.col("aeroport").alias("aeroport_key"), F.coalesce(F.col("nom"), F.lit("Inconnu")).alias("nom"),
            "latitude", "longitude"), "gold", "dim_aeroport", "aeroport_key")

cle_avion = F.coalesce(F.col("tailnum"), F.lit("UNK"))
fusionner(e.select(cle_avion.alias("tailnum")).distinct().join(lire("silver", "planes"), "tailnum", "left")
    .select(F.col("tailnum").alias("avion_key"), F.coalesce(F.col("constructeur"), F.lit("Inconnu")).alias("constructeur"),
            F.coalesce(F.col("modele"), F.lit("Inconnu")).alias("modele"), "annee_construction", "sieges"),
    "gold", "dim_avion", "avion_key")

# COMMAND ----------

fusionner(e.select(
    "vol_key", F.col("date_vol").alias("date_key"), F.col("compagnie").alias("compagnie_key"),
    F.col("origine").alias("aeroport_dep_key"), F.col("destination").alias("aeroport_arr_key"),
    cle_avion.alias("avion_key"), "numero_vol", "heure", "is_annule", "retard_depart_min", "retard_arrivee_min",
    "distance_miles", "visibilite_miles", "rafale_mph", "pluie_pouce", "is_meteo_connue", "is_meteo_defavorable",
    "is_sieges_connus", "pax_estimes", "cout_retard_usd", "taux_usd_tnd", "cout_retard_tnd"),
    "gold", "fact_vols", "vol_key")

# COMMAND ----------

# Contrôles : aucune clé orpheline, aucun doublon
f = lire("gold", "fact_vols")
for cle, dim, cle_dim in [("date_key", "dim_date", "date_key"), ("compagnie_key", "dim_compagnie", "compagnie_key"),
                          ("aeroport_dep_key", "dim_aeroport", "aeroport_key"),
                          ("aeroport_arr_key", "dim_aeroport", "aeroport_key"), ("avion_key", "dim_avion", "avion_key")]:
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
