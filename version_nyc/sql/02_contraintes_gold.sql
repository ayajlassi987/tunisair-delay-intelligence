-- A exécuter UNE FOIS, après la première exécution réussie de 03_gold.
-- Dans Unity Catalog, PK et FK sont informatives (non vérifiées) : les contrôles réels sont dans 03_gold.
USE CATALOG tp_decisionnel_dbx_groupe_xx;
USE SCHEMA gold;

ALTER TABLE dim_date     ALTER COLUMN date_key     SET NOT NULL;
ALTER TABLE dim_aeroport ALTER COLUMN aeroport_key SET NOT NULL;
ALTER TABLE dim_avion    ALTER COLUMN avion_key    SET NOT NULL;
ALTER TABLE dim_compagnie   ALTER COLUMN compagnie_key   SET NOT NULL;
ALTER TABLE fact_vols    ALTER COLUMN vol_key      SET NOT NULL;

ALTER TABLE dim_date     ADD CONSTRAINT pk_date     PRIMARY KEY (date_key);
ALTER TABLE dim_aeroport ADD CONSTRAINT pk_aeroport PRIMARY KEY (aeroport_key);
ALTER TABLE dim_avion    ADD CONSTRAINT pk_avion    PRIMARY KEY (avion_key);
ALTER TABLE dim_compagnie   ADD CONSTRAINT pk_compagnie   PRIMARY KEY (compagnie_key);
ALTER TABLE fact_vols    ADD CONSTRAINT pk_vols     PRIMARY KEY (vol_key);

ALTER TABLE fact_vols ADD CONSTRAINT fk_date   FOREIGN KEY (date_key)         REFERENCES dim_date (date_key);
ALTER TABLE fact_vols ADD CONSTRAINT fk_dep    FOREIGN KEY (aeroport_dep_key) REFERENCES dim_aeroport (aeroport_key);
ALTER TABLE fact_vols ADD CONSTRAINT fk_arr    FOREIGN KEY (aeroport_arr_key) REFERENCES dim_aeroport (aeroport_key);
ALTER TABLE fact_vols ADD CONSTRAINT fk_avion  FOREIGN KEY (avion_key)        REFERENCES dim_avion (avion_key);
ALTER TABLE fact_vols ADD CONSTRAINT fk_compagnie FOREIGN KEY (compagnie_key)       REFERENCES dim_compagnie (compagnie_key);
