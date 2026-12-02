-- A exécuter dans SQL Editor après le pipeline (captures et chiffres du rapport).
USE CATALOG tp_decisionnel_dbx_groupe_xx;

-- 1. Volume et qualité
SELECT COUNT(*) AS nb_vols FROM gold.fact_vols;
SELECT * FROM silver.qualite_log;
SELECT motif_rejet, COUNT(*) AS nb FROM silver.rejets GROUP BY motif_rejet;

-- 2. Colonnes techniques Bronze
SELECT _ingestion_date, _source_file, _batch_id, COUNT(*) AS nb FROM bronze.flights_raw GROUP BY ALL;
SELECT _ingestion_date, _source_api, _batch_id FROM bronze.exchange_raw;

-- 3. Météo : retard, annulations, coût (NULL = météo inconnue)
SELECT is_meteo_defavorable, COUNT(*) AS vols, ROUND(AVG(retard_arrivee_min), 1) AS retard_moyen,
       ROUND(AVG(CAST(is_annule AS INT)) * 100, 2) AS pct_annules, ROUND(SUM(cout_retard_tnd) / 1e6, 1) AS cout_m_tnd
FROM gold.fact_vols GROUP BY is_meteo_defavorable;

-- 4. Compagnies et heures
SELECT c.nom, COUNT(*) AS vols, ROUND(AVG(f.retard_arrivee_min), 1) AS retard_moyen,
       ROUND(SUM(f.cout_retard_tnd) / 1e6, 1) AS cout_m_tnd
FROM gold.fact_vols f JOIN gold.dim_compagnie c USING (compagnie_key) GROUP BY c.nom ORDER BY cout_m_tnd DESC;
SELECT heure, COUNT(*) AS vols, ROUND(AVG(retard_arrivee_min), 1) AS retard_moyen
FROM gold.fact_vols GROUP BY heure ORDER BY heure;

-- 5. Historique Delta (MERGE successifs)
DESCRIBE HISTORY gold.fact_vols;
