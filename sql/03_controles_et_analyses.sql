-- A exécuter dans SQL Editor après le pipeline. Sert aux captures d'écran et au rapport.
USE CATALOG tp_decisionnel_dbx_groupe_02;

-- 1. Volume : la consigne demande au moins 1000 lignes
SELECT COUNT(*) AS nb_vols FROM gold.fact_vols;

-- 2. Qualité des données
SELECT * FROM silver.qualite_log;
SELECT motif_rejet, COUNT(*) AS nb FROM silver.rejets GROUP BY motif_rejet;

-- 3. Colonnes techniques Bronze
SELECT _ingestion_date, _source_file, _batch_id, COUNT(*) AS nb FROM bronze.flights_raw GROUP BY ALL;
SELECT _ingestion_date, _source_api, _batch_id FROM bronze.exchange_raw;

-- 4. Statuts réellement présents (pour confirmer STATUTS_EXCLUS et les libellés)
SELECT statut_key, COUNT(*) AS nb, AVG(retard_min) AS retard_moyen FROM gold.fact_vols GROUP BY statut_key;

-- 5. Types d'avion présents (pour compléter SIEGES_PAR_TYPE)
SELECT d.type_avion, d.sieges_estimes, COUNT(*) AS nb
FROM gold.fact_vols f JOIN gold.dim_avion d USING (avion_key) GROUP BY ALL ORDER BY nb DESC;

-- 6. Top 10 des lignes par exposition
SELECT aeroport_dep_key, aeroport_arr_key, COUNT(*) AS vols, ROUND(AVG(retard_min), 1) AS retard_moyen,
       ROUND(SUM(cout_ce261_tnd)) AS exposition_tnd
FROM gold.fact_vols GROUP BY ALL ORDER BY exposition_tnd DESC LIMIT 10;

-- 7. Retards de 3 h et plus : avec ou sans météo défavorable (NULL = météo inconnue)
SELECT is_meteo_defavorable, COUNT(*) AS vols_ce261, ROUND(SUM(cout_ce261_tnd)) AS exposition_tnd
FROM gold.fact_vols WHERE is_ce261 GROUP BY is_meteo_defavorable;

-- 8. Historique Delta (montre les MERGE successifs)
DESCRIBE HISTORY gold.fact_vols;
