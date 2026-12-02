# Retards de vols à New York : coût pour les passagers et lien avec la météo

Version du projet avec des données **réelles déjà présentes dans `data/`** (aucun téléchargement nécessaire).
Remplacez partout `xx` / `XX` par votre numéro de groupe (par exemple `03`).

---

# A. Le projet

| | |
|---|---|
| **Question** | Quels vols, compagnies et heures coûtent le plus de temps aux passagers, et quelle part coïncide avec une météo défavorable ? |
| **Cible** | Responsable des opérations des aéroports de New York (EWR, JFK, LGA) |
| **Valeur ajoutée** | Convertir les minutes de retard en **coût estimé en TND** et cibler où agir |
| **Décisions possibles** | Lisser les créneaux du soir, renforcer les équipes les jours de mauvais temps, traiter une compagnie |

## Sources

| Source | Type | Rôle |
|---|---|---|
| `flights.csv` : 336 776 vols de 2013 | CSV | **Principale** |
| `weather.csv` : météo horaire des 3 aéroports | CSV | Complémentaire : visibilité, rafales, pluie |
| `airports.csv`, `planes.csv`, `airlines.csv` | CSV | Référentiels, dont les **sièges** |
| ExchangeRate (`open.er-api.com`) | **API JSON** | Complémentaire : USD→TND |

Les 5 CSV viennent du paquet [nycflights13](https://pypi.org/project/nycflights13/), licence **CC0** d'après PyPI. Citez-le dans le rapport.

## Architecture et schéma en étoile

`CSV + API → Bronze (brut) → Silver (propre, enrichi, rejets) → Gold (étoile) → Power BI`

Grain de `fact_vols` : **un vol prévu**.

```
       dim_date            dim_compagnie
            \                 /
             ── fact_vols ───
            /       |         \
 dim_aeroport  dim_aeroport   dim_avion
   (départ)      (arrivée)
```

Mesures : retards au départ et à l'arrivée, annulation, météo, passagers estimés, coût USD et TND.

## Formule du coût

`coût = (retard à l'arrivée > 0, en heures) × sièges × 80 % × 47 USD`, puis conversion en TND.

Dites « **coût estimé** du temps des passagers », jamais « perte réelle », et « **coïncide avec** » la météo, jamais « causé par ».

## Fichiers

| Fichier | Où | Rôle |
|---|---|---|
| [scripts/01_preparer.py](scripts/01_preparer.py) | PC | Recrée `data/*.csv` (déjà fait) |
| [sql/01_setup.sql](sql/01_setup.sql) | SQL Editor | Catalogue, schémas, volume |
| [notebooks/](notebooks/) | Workspace | Config, Bronze, Silver, Gold |
| [sql/02_contraintes_gold.sql](sql/02_contraintes_gold.sql) | SQL Editor | Clés PK/FK |
| [sql/03_controles_et_analyses.sql](sql/03_controles_et_analyses.sql) | SQL Editor | Preuves et analyses |
| [workflow/job.yml](workflow/job.yml) | Jobs | Orchestration |
| [powerbi/mesures.dax](powerbi/mesures.dax) | Power BI | Mesures |

## Ce qui a été testé

| Élément | État |
|---|---|
| Préparation, logique Bronze/Silver/Gold sur **toutes les données réelles** (Spark 3.5.3, ANSI) | **Testé**, deux passages identiques |
| Fichier de secours `exchange.json` | **Testé** (taux du 30/11/2026) |
| API ExchangeRate | Répondait le 30/11, injoignable depuis le PC au dernier test : à vérifier sur Databricks |
| Delta, `MERGE`, `OPTIMIZE`, vues, SQL, workflow, DAX, Power BI | **Non testés** (aucun espace Databricks disponible) |

---

# B. Les choix et leurs raisons

| Choix | Pourquoi | Limite ou alternative écartée |
|---|---|---|
| Données `nycflights13` | Réelles, ouvertes, retard **à l'arrivée**, défauts naturels | Jeu de 2013, très connu ; l'originalité vient du coût et de la météo |
| Databricks Free Edition | Gratuit, Unity Catalog inclus | Azure : abonnement |
| PySpark `spark.read` et `requests` | Outils cités par l'énoncé | Kafka, Auto Loader : inutiles sans flux |
| Bronze tout en `STRING` | Garde `NA` et les erreurs d'origine | `inferSchema` les masquerait |
| Bronze en ajout, Silver en remplacement, Gold en `MERGE` | Relance sans doublons | Ajout seul : doublerait les faits |
| Étoile, clés naturelles | Simple, lisible, stable | Pas d'historisation des dimensions |
| `vol_key` = SHA-256 de la clé métier | Même vol → même clé, nécessaire au MERGE | Clé longue |
| Deux vues d'aéroport | Power BI n'a qu'une relation active entre deux tables | `USERELATIONSHIP` : plus complexe |
| Codes inconnus conservés | 4 destinations (dont San Juan) absentes du référentiel | Une jointure interne perdrait des vols |
| Contrôles dans `03_gold` | Les FK Unity Catalog ne sont pas vérifiées | Aucune |
| `ZORDER (date_key, aeroport_dep_key)` | Filtres fréquents | Utile surtout sur gros volumes |
| Databricks Workflows, Power BI | Intégré, connecteur natif | Airflow, Streamlit : plus lourds |
| Avance = coût 0 | Une avance ne compense pas un retard | Ignore le gain éventuel |
| 80 % de remplissage, 47 USD/h | Hypothèses modifiables dans `00_config` | **Valeur horaire à sourcer** (DOT ou FAA) |
| 150 sièges par défaut | Environ 52 600 vols sans avion connu | Drapeau `is_sieges_connus` |
| Visibilité < 3 miles, rafales ≥ 35 mph ou pluie ≥ 0,1 pouce | Seuils simples | Météo du **départ** seulement |
| Taux de change actuel | L'API gratuite ne donne que lui | Valeur « au taux d'aujourd'hui » |
| Vols annulés : coût 0 | Pas de retard mesuré | **Sous-estime** le coût total |

## Qualité des données

| Problème | Origine | Traitement |
|---|---|---|
| Annulations (8 255), retards d'arrivée vides (9 430) | **Réel** | Retard `NULL`, coût `0.0` |
| Avion absent de `planes.csv` ou non renseigné (52 606 vols) | **Réel** | Valeur par défaut et drapeau |
| Vols sans météo (1 556) | **Réel** | Météo `NULL` |
| Destinations inconnues (7 602 vols) | **Réel** | « Inconnu » |
| Doublons (3 404), casse et espaces (3 318), mois 13 (341) | **Injecté** | Dédoublonnage, `upper`/`trim`, `silver.rejets` |

Un retard `NULL` ne devient pas 0 : 0 signifierait « à l'heure ». La consigne vise les **montants**. Dites dans le rapport que certaines anomalies sont injectées.

---

# C. Guide de réalisation

**1. Fichiers.** Déjà dans `data/`. Pour les recréer : `python scripts/01_preparer.py` depuis `version_nyc`.

**2. Environnement (partie 1).** Compte Databricks Free Edition ; démarrez le SQL Warehouse ; exécutez `sql/01_setup.sql`. Si `CREATE CATALOG` échoue : **Catalog > Create catalog**, stockage par défaut, puis la suite. 📸 **Capture 1** : arborescence (à refaire avec les tables).

**3. Test de l'API**, dans un notebook :

```python
import requests
print(requests.get("https://open.er-api.com/v6/latest/EUR", timeout=30).status_code)  # attendu : 200
```

En cas d'échec, `exchange.json` prend le relais. **Attention :** c'est alors un fichier, pas un appel d'API en direct. Dites-le dans le rapport.

**4. Dépôt.** **Catalog > bronze > raw_landing > Upload** : `flights.csv`, `weather.csv`, `airports.csv`, `planes.csv`, `airlines.csv`, `exchange.json`.

**5. Notebooks.** Workspace, dossier `retards_nyc` : importez les 4 fichiers de `notebooks/` **dans le même dossier**. Remplacez `xx` dans `00_config`.

**6. Exécution (parties 2 à 4).** Dans l'ordre :

| Notebook | Résultat attendu avec ces fichiers |
|---|---|
| `01_bronze` | `flights_raw` : 340 180 lignes |
| `02_silver` | 347 rejets, 3 398 doublons, **336 435** vols |
| `03_gold` | « Contrôles OK : 336435 vols » |

Les 347 rejets sont les 341 dates invalides et 6 de leurs doublons.

**7. Clés et contrôles.** `sql/02_contraintes_gold.sql` (**une seule fois**), puis `sql/03_controles_et_analyses.sql`. Relancez `03_gold` : le nombre de vols ne change pas. 📸 `qualite_log`, `rejets`, `DESCRIBE HISTORY`.

**8. Workflow (partie 5).** **Jobs & Pipelines > Create job**, nom `Workflow_RetardsNYC_ETL_Groupe_XX` :

| Tâche | Notebook | Dépend de |
|---|---|---|
| `Ingestion_Bronze` | `01_bronze` | rien |
| `Transformation_Silver` | `02_silver` | `Ingestion_Bronze` |
| `Aggregation_Gold` | `03_gold` | `Transformation_Silver` |

Paramètre `catalog`, planification quotidienne 00:00 **UTC** (`0 0 0 * * ?`), e-mail sur **Failure**. 📸 **Capture 2** : graphe vert. Pour prouver l'alerte : mettez un faux catalogue, lancez, capturez l'e-mail, **remettez la bonne valeur**.

**9. Power BI (partie 6).** **SQL Warehouses > Connection details** : copiez *Server hostname* et *HTTP path*. Power BI : **Obtenir les données > Databricks**, mode Import. Chargez `fact_vols`, `dim_date`, `dim_compagnie`, `dim_avion`, `v_dim_aeroport_depart`, `v_dim_aeroport_arrivee`. Reliez chaque clé à celle de `fact_vols` (1 vers plusieurs) : départ sur `aeroport_dep_key`, arrivée sur `aeroport_arr_key`. 📸 **Capture 3** : étoile. Copiez les mesures du fichier DAX.

| Page | Visuels |
|---|---|
| **Direction** | Cartes (vols, ponctualité, annulations, coût TND), courbe mensuelle |
| **Opérations** | Retard par heure, top compagnies, carte des destinations |
| **Météo** | Retard et annulation selon `is_meteo_defavorable`, curseur Remplissage |

📸 **Capture 4** : chaque page, sans jeton visible.

| Symptôme | Solution |
|---|---|
| `Déposez flights.csv` | Nom ou dossier incorrect |
| `Catalog ... not found` | `xx` non remplacé (config ou paramètre du job) |
| `%run` introuvable | Notebooks pas dans le même dossier |
| Nouveau fichier ignoré | `DROP TABLE IF EXISTS tp_decisionnel_dbx_groupe_xx.bronze.flights_raw;` puis relancer |

> Si vous avez déjà exécuté la version Tunisair, utilisez un catalogue vide ou supprimez ses tables : `flights_raw` et `fact_vols` portent le même nom mais pas les mêmes colonnes.

---

# D. Rapport et soutenance

## Résultats obtenus sur ces données (à retrouver dans votre tableau de bord)

| Constat | Chiffre |
|---|---|
| Ponctualité à 15 min (vols mesurés) | 76,3 % |
| Retard moyen à l'arrivée | 6,9 min |
| Coût estimé | 438,7 M USD, soit 1 343,5 M TND (1 USD = 3,062 TND) |
| Retard moyen par météo défavorable | 28,4 min, contre 5,5 sinon |
| Annulations par météo défavorable | 8,4 %, contre 2,1 % sinon |
| Part du coût par météo défavorable | environ 12 %, pour 6 % des vols |
| Heures | En avance en moyenne de 5 h à 9 h ; plus de 16 min de retard à 17 h et de 19 h à 21 h |
| Mois les plus retardés | Juin, juillet, décembre |

Les montants en TND changent avec le taux du jour. **Lecture utile :** la mauvaise météo pèse deux fois sa part des vols, mais **environ 88 % du coût survient sans elle** (au départ) : il faut aussi agir sur l'organisation, surtout le soir.

## Plan du rapport

1. Contexte, question, cible
2. Sources et hétérogénéité
3. Architecture (**Capture 1**)
4. Bronze, Silver et qualité
5. Gold, choix et optimisation
6. Workflow et alerte (**Capture 2**)
7. Modèle et tableau de bord (**Captures 3 et 4**)
8. Constats, limites, répartition du travail

## Correspondance avec l'énoncé

| Exigence | Réponse |
|---|---|
| ≥ 1 000 faits, 2 dimensions | 336 435 faits, 4 dimensions |
| Sources hétérogènes | CSV et API JSON |
| DateKey STRING → DATE, doublons, nulls | `02_silver` |
| Enrichissement par API | Conversion USD→TND |
| Relations, optimisation | `03_gold`, `02_contraintes_gold.sql` |
| 3 tâches, alerte, 00:00 UTC | Étape 8 |

## Questions probables

| Question | Réponse |
|---|---|
| Pourquoi trois couches ? | Brut rejouable, propre, prêt pour l'analyse |
| Et si on relance ? | Bronze ignore les fichiers connus, Silver remplace, Gold fusionne : pas de doublons |
| Pourquoi planifier sur 2013 ? | Le taux de change évolue ; le pipeline est prêt pour un flux récent |
| Pourquoi pas la Tunisie ? | Les données Tunisair n'étaient pas accessibles ; la méthode se transpose |
| Est-ce le coût réel ? | Non : hypothèses affichées, annulations non chiffrées |
