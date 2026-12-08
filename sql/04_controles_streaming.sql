-- Contrôles de la partie streaming, à exécuter en entier (Ctrl+A puis Run) pendant ou après une simulation.
USE CATALOG tp_decisionnel_dbx_groupe_02;

-- 1. Bilan du flux : reçus, rejetés, dédoublonnés, alertes
SELECT * FROM gold.live_suivi_flux;

-- 2. Les micro-lots : chaque _batch_id correspond à une exécution déclenchée par l'arrivée de fichiers
SELECT _batch_id, MIN(_ingestion_date) AS debut, COUNT(DISTINCT _source_file) AS fichiers, COUNT(*) AS evenements
FROM bronze.flight_events_raw GROUP BY _batch_id ORDER BY debut;

-- 3. Valeurs illisibles conservées par Auto Loader (au lieu de faire échouer le flux)
SELECT event_id, retard_min, _rescued_data FROM bronze.flight_events_raw WHERE _rescued_data IS NOT NULL;

-- 4. Doublons reçus (même event_id plusieurs fois) : présents en Bronze, absents en Silver
SELECT event_id, COUNT(*) AS recus FROM bronze.flight_events_raw GROUP BY event_id HAVING COUNT(*) > 1;

-- 5. Latence : délai entre l'envoi d'un événement et son arrivée en Silver
SELECT ROUND(AVG(UNIX_TIMESTAMP(_ingestion_date) - UNIX_TIMESTAMP(emis_le)), 1) AS latence_bronze_s,
       MAX(_ingestion_date) AS dernier_evenement
FROM silver.flight_events;

-- 6. Indicateurs par heure et alertes
SELECT * FROM gold.live_kpi_heure ORDER BY debut_fenetre DESC, nb_vols DESC LIMIT 20;
SELECT * FROM gold.live_alertes_ce261 ORDER BY event_time DESC;

-- 7. Historique des écritures (preuve des micro-lots successifs)
DESCRIBE HISTORY silver.flight_events;
