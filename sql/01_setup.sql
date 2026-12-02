-- A exécuter UNE FOIS dans Databricks > SQL Editor. Remplacez xx par votre numéro de groupe partout.
-- Si CREATE CATALOG échoue (stockage par défaut), créez le catalogue dans
-- Catalog > Create catalog > "Use default storage", puis exécutez la suite.
CREATE CATALOG IF NOT EXISTS tp_decisionnel_dbx_groupe_02;

CREATE SCHEMA IF NOT EXISTS tp_decisionnel_dbx_groupe_02.bronze;
CREATE SCHEMA IF NOT EXISTS tp_decisionnel_dbx_groupe_02.silver;
CREATE SCHEMA IF NOT EXISTS tp_decisionnel_dbx_groupe_02.gold;
CREATE VOLUME IF NOT EXISTS tp_decisionnel_dbx_groupe_02.bronze.raw_landing;