# Retards de vols Tunisair : coût et lien avec la météo

Projet d'informatique décisionnelle (3ID, 2026-2027) : conception, choix justifiés et guide de réalisation.

**Comment lire ce guide :** la partie A explique le projet, la partie B justifie les choix, la partie C se suit pas à pas, la partie D prépare le rapport et la soutenance.
Remplacez partout `xx` par votre numéro de groupe (par exemple `03`).

---

# A. Le projet

## A1. Problème, cible et valeur

| | |
|---|---|
| **Question** | Quels vols et quelles lignes coûtent le plus à Tunisair, et quelle part coïncide avec une météo défavorable ? |
| **Cible** | Direction des opérations (lignes et appareils à traiter) et service juridique (vols indemnisables) |
| **Valeur ajoutée** | Transformer des minutes de retard en **exposition financière en TND**, et isoler les vols à examiner en priorité |
| **Décisions possibles** | Revoir les marges horaires d'une ligne, réaffecter un appareil, provisionner les indemnités, trier les réclamations |

**Pourquoi le CE 261 ?** Ce règlement européen indemnise les passagers en cas de retard de 3 h ou plus à l'arrivée. Tunisair n'étant pas une compagnie de l'UE, seuls ses vols **au départ** de l'UE (et pays associés) sont concernés. Barème : 250 € jusqu'à 1 500 km, 400 € de 1 500 à 3 500 km, 600 € au-delà ([résumé EUR-Lex](https://eur-lex.europa.eu/EN/legal-content/summary/eu-air-passenger-rights-in-case-of-denied-boarding-a-delayed-flight-or-a-cancelled-flight.html)).

**Pourquoi la météo ?** Une circonstance extraordinaire peut exonérer la compagnie. La météo indique donc les vols où cet argument est à examiner.

> **Vocabulaire à respecter :** dites « exposition maximale estimée », jamais « coût réel ». Dites « coïncide avec » une météo défavorable, jamais « causé par ».

## A2. Les sources

| Source | Type | Rôle | Obtention |
|---|---|---|---|
| Vols Tunisair ([Zindi](https://zindi.world/competitions/flight-delay-prediction-challenge/data)) | CSV | **Principale** (faits) | Compte Zindi |
| [OurAirports](https://davidmegginson.github.io/ourairports-data/airports.csv) | CSV | Complémentaire : pays, coordonnées | Script fourni |
| Open-Meteo (archive) | API JSON | Complémentaire : pluie, rafales, neige | Notebook Bronze |
| ExchangeRate (`open.er-api.com`) | API JSON | Complémentaire : taux EUR→TND | Notebook Bronze |

L'énoncé demande « 2 sources » puis « vos 3 sources ». Nous en avons 4, ce qui couvre les deux lectures.

## A3. Architecture

```
 CSV vols ──────┐
 CSV aéroports ─┤      BRONZE               SILVER                  GOLD
 API météo ─────┼──► *_raw (brut) ──► nettoyé, typé, enrichi ──► étoile ──► Power BI
 API change ────┘     + 3 colonnes      + rejets                 + MERGE
                      techniques        + qualite_log            + OPTIMIZE

 Workflow quotidien 00:00 UTC : Ingestion_Bronze → Transformation_Silver → Aggregation_Gold
```

## A4. Schéma en étoile

Grain de la table de faits : **un vol prévu, identifié par date + numéro + départ + arrivée + heure prévue**.

```
        dim_date                 dim_avion
            \                       /
             \                     /
               ───  fact_vols  ───
             /         |           \
  dim_aeroport    dim_aeroport    dim_statut
    (départ)        (arrivée)
```

| Table | Clé | Contenu |
|---|---|---|
| `fact_vols` | `vol_key` | `date_key`, `aeroport_dep_key`, `aeroport_arr_key`, `avion_key`, `statut_key`, retard, distance, météo, `is_ce261`, `pax_estimes`, coûts EUR et TND |
| `dim_date` | `date_key` (DATE) | année, trimestre, mois, jour, week-end, saison |
| `dim_aeroport` | `aeroport_key` (IATA) | nom, ville, pays, coordonnées, départ couvert par le CE 261 |
| `dim_avion` | `avion_key` | type, sièges estimés |
| `dim_statut` | `statut_key` | libellé |

## A5. Les fichiers fournis

| Fichier | Où il s'utilise | Rôle |
|---|---|---|
| [scripts/02_preparer_vols.py](scripts/02_preparer_vols.py) | PC | `Train.csv` → `data/flights.csv`, avec anomalies |
| [scripts/01_telecharger_sources.py](scripts/01_telecharger_sources.py) | PC | Aéroports, taux, météo de secours |
| [sql/01_setup.sql](sql/01_setup.sql) | Databricks, SQL Editor | Catalogue, schémas, volume |
| [notebooks/00_config.py](notebooks/00_config.py) | Databricks, Workspace | Paramètres et fonctions communes |
| [notebooks/01_bronze.py](notebooks/01_bronze.py) | Databricks, Workspace | Ingestion |
| [notebooks/02_silver.py](notebooks/02_silver.py) | Databricks, Workspace | Nettoyage et enrichissement |
| [notebooks/03_gold.py](notebooks/03_gold.py) | Databricks, Workspace | Étoile, MERGE, optimisation |
| [sql/02_contraintes_gold.sql](sql/02_contraintes_gold.sql) | Databricks, SQL Editor | Clés PK/FK |
| [sql/03_controles_et_analyses.sql](sql/03_controles_et_analyses.sql) | Databricks, SQL Editor | Preuves pour le rapport |
| [workflow/job.yml](workflow/job.yml) | Databricks, Jobs | Orchestration |
| [powerbi/mesures.dax](powerbi/mesures.dax) | Power BI Desktop | Mesures |

## A6. Ce qui a été testé, et ce qui ne l'a pas été

| Élément | État |
|---|---|
| Scripts Python : `--demo`, téléchargement du taux et de la météo (`--meteo`, un aéroport) | **Testés** ; `airports.csv` téléchargé à part, à la même adresse |
| Logique Bronze, Silver, Gold sous Spark 3.5.3 en mode ANSI, 3 000 vols **fictifs**, vraies API | **Testée** : 3 085 lignes brutes → 18 rejets, 85 doublons retirés → 2 982 vols |
| Relance complète | **Testée** : toujours 2 982 vols |
| Écritures Delta, `MERGE`, `OPTIMIZE`, vues | **Non testés** : simulés en mémoire, aucun espace Databricks disponible |
| SQL, `job.yml`, DAX, Power BI | **Non testés** |
| Vrai `Train.csv` de Zindi | **Non testé** : fichier absent du dossier |

---

# B. Les choix et leurs raisons

## B1. Choix techniques

| Choix | Pourquoi | Alternative écartée |
|---|---|---|
| **Databricks Free Edition** | Gratuit, Unity Catalog et SQL Warehouse inclus | Azure : demande un abonnement |
| **PySpark `spark.read`** pour les CSV | « Recommandé » dans l'énoncé ; fichiers statiques | Auto Loader, Kafka : inutiles sans flux continu |
| **`requests`** pour les API | Outil de l'énoncé pour une API | Airbyte : environnement à installer |
| **Bronze tout en `STRING`** | Conserve l'original ; l'erreur reste visible et rejouable | `inferSchema` : masque les dates invalides |
| **JSON d'API stocké brut** | On peut réextraire d'autres champs sans rappeler l'API | Aplatir dès Bronze : perte d'information |
| **Bronze en ajout, fichiers déjà lus ignorés** | Relance sans doublons ; historique des taux conservé | Écrasement : perd l'historique |
| **Silver en remplacement** | Entièrement recalculable depuis Bronze | MERGE : plus complexe, sans gain ici |
| **Gold en `MERGE`** | Relance sans doublons, historique Delta parlant | Ajout : doublerait les faits chaque nuit |
| **Cache météo dans le volume** | Open-Meteo a un quota ; l'historique ne change pas | Rappeler l'API chaque nuit |
| **Databricks Workflows** | Intégré, graphe pour la capture, alertes e-mail | Airflow : serveur à gérer |
| **Power BI** | Connecteur natif, DAX, curseur de simulation | Streamlit : plus de code |

## B2. Choix de modélisation

| Choix | Pourquoi |
|---|---|
| Schéma en **étoile** | Simple pour Power BI, peu de jointures, exigé par l'énoncé |
| **Grain = un vol** | Niveau le plus fin : toute agrégation reste possible |
| `date_key` de type **DATE** | L'énoncé impose la conversion STRING → DATE |
| **Clés naturelles** (code IATA, code appareil) | Courtes, stables, lisibles ; pas d'historisation à gérer |
| **`vol_key` = SHA-256** de la clé métier | Même vol → même clé à chaque exécution : indispensable au MERGE |
| `dim_aeroport` utilisée **deux fois**, via deux vues | Power BI n'accepte qu'une relation active entre deux tables |
| `dim_date` **continue** | Pas de trou dans les courbes |
| **Aéroports inconnus conservés** (« Inconnu ») | Une jointure interne supprimerait des vols sans prévenir |
| PK/FK déclarées **et** contrôles dans `03_gold` | Dans Unity Catalog les clés sont informatives : seul le contrôle protège |
| `ZORDER (date_key, aeroport_dep_key)` | Les filtres les plus fréquents du tableau de bord |

## B3. Choix métier

| Choix | Pourquoi | Limite à citer |
|---|---|---|
| Seuil **180 min** | Seuil d'indemnisation du CE 261 | Il vise l'**arrivée** ; Zindi ne précise pas ce que mesure `target` |
| Pays couverts : **UE + Royaume-Uni, Islande, Norvège, Suisse** | Les données datent (à confirmer) de 2016-2018, avant le Brexit | À revoir pour des données récentes |
| Distance par **Haversine** | Les coordonnées sont disponibles | Distance théorique, pas la route volée |
| Passagers = **sièges × 75 %** | Nombre réel absent | Hypothèse, d'où le curseur Power BI |
| **Sièges par type** | Ordres de grandeur | À compléter avec vos types (requête 5) |
| Mauvaise météo : **rafales ≥ 60 km/h, pluie ≥ 20 mm ou neige ≥ 1 cm** | Seuils simples, dans `00_config` | Hypothèse ; météo **du jour**, pas de l'heure du vol |
| Pire valeur entre **départ et arrivée** | Les deux peuvent retarder | Ignore la météo en route |
| **Pas de brouillard** | La visibilité historique testée était vide | Cause de retard non mesurée |
| **Taux de change actuel** | L'API gratuite ne donne que le taux courant | Valeur « au taux d'aujourd'hui » |
| Statuts `DEL` et `SCH` **exclus** du coût | Supposés non opérés | À confirmer (requête 4) |

## B4. Choix de qualité des données

| Problème | Traitement | Raison |
|---|---|---|
| Doublons | Une ligne par clé métier, la plus récente | Consigne |
| Casse et espaces (`"tun "`) | `upper` + `trim` | Sinon les jointures échouent |
| Dates en plusieurs formats | Deux formats reconnus | Consigne DateKey |
| Date impossible (`2016-13-45`) | Table `silver.rejets`, avec motif | On ne supprime pas en silence |
| Montants nuls | `0.0` | Consigne |
| **Retard nul** | Reste `NULL` | `0` voudrait dire « à l'heure » et fausserait la ponctualité |
| **Météo nulle** | Reste `NULL` | `0 mm` voudrait dire « pas de pluie » |
| Code IATA en double | Le plus grand aéroport | Évite de multiplier les vols à la jointure |

Les deux lignes en gras sont une interprétation de la consigne, qui vise les **montants**. Soyez prêt(e) à l'expliquer.

**Anomalies injectées :** le script en ajoute (doublons, casse, dates, retards vides) avec une graine fixe. Leur nombre est dans `data/anomalies_injectees.json`. Dites-le clairement dans le rapport.

---

# C. Guide de réalisation

## Étape 1 : Préparer les fichiers (PC)

1. Créez un compte Zindi, rejoignez la compétition et **lisez les conditions d'utilisation**. Ne publiez pas ces données sur GitHub.
2. Téléchargez `Train.csv` dans `Atelier_ID\data\`.
3. Dans VS Code, ouvrez un terminal dans `Atelier_ID` :

```powershell
python scripts/02_preparer_vols.py
python scripts/01_telecharger_sources.py
```

4. Vérifiez : `data/` contient `flights.csv`, `airports.csv`, `exchange.json`, `anomalies_injectees.json`.

**Pas encore de `Train.csv` ?** `python scripts/02_preparer_vols.py --demo` crée 3 000 vols fictifs pour répéter. **À ne pas utiliser pour le rendu.** Avant de passer aux vraies données, suivez « Repartir de zéro » à la fin de cette partie.

**Message « Colonnes manquantes » ?** Le fichier diffère de ce qui est attendu. Le script affiche les colonnes trouvées : adaptez `02_silver`.

## Étape 2 : Créer l'environnement (énoncé, partie 1)

1. Créez un compte Databricks Free Edition.
2. **SQL Warehouses** : démarrez l'entrepôt (Free Edition en autorise [un seul](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations), 2X-Small).
3. **SQL Editor** : collez `sql/01_setup.sql`, remplacez `xx`, exécutez.
4. Si `CREATE CATALOG` échoue : **Catalog > Create catalog**, stockage par défaut, puis exécutez la suite.

✅ *Contrôle :* dans Catalog, 3 schémas et le volume `raw_landing`. 📸 **Capture 1 : arborescence Unity Catalog** (refaites-la après l'étape 7, avec les tables).

## Étape 3 : Tester l'accès aux API

Nouveau notebook Databricks :

```python
import requests
print(requests.get("https://open.er-api.com/v6/latest/EUR", timeout=30).status_code)
print(requests.get("https://archive-api.open-meteo.com/v1/archive?latitude=36.85&longitude=10.22"
                   "&start_date=2016-01-01&end_date=2016-01-02&daily=precipitation_sum", timeout=30).status_code)
```

| Résultat | Action |
|---|---|
| `200` et `200` | Continuez |
| Erreur réseau | Free Edition limite l'accès Internet sortant. Sur le PC : `python scripts/01_telecharger_sources.py --meteo`, puis étape 4 avec le dossier `weather` |

## Étape 4 : Déposer les fichiers

**Catalog > votre catalogue > bronze > raw_landing > Upload to this volume** : déposez `flights.csv` et `airports.csv`. Ajoutez `exchange.json` en secours et, si besoin, les JSON dans un sous-dossier `weather`.

## Étape 5 : Importer les notebooks

1. **Workspace > votre dossier > Create > Folder** : `retards_tunisair`.
2. **Import** les 4 fichiers de `notebooks/` : Databricks les reconnaît comme notebooks grâce à leur première ligne.
3. Vérifiez les noms : `00_config`, `01_bronze`, `02_silver`, `03_gold`, **dans le même dossier** (pour `%run ./00_config`).
4. Dans `00_config`, remplacez `xx` dans `tp_decisionnel_dbx_groupe_xx`.

## Étape 6 : Exécuter à la main

| Notebook | Ce qu'il fait | Contrôle |
|---|---|---|
| `01_bronze` (énoncé, partie 2) | 4 tables `*_raw` avec colonnes techniques | Message « aéroports météo ajoutés » |
| `02_silver` (partie 3) | Nettoie, rejette, enrichit | `qualite_log` affiché, `lignes silver` ≥ 1000 |
| `03_gold` (partie 4) | Dimensions, faits, optimisation | « Contrôles OK » |

La météo prend environ 10 s par aéroport. Après 60 aéroports ou un quota atteint, le notebook s'arrête proprement : relancez-le jusqu'à ce que `meteo inconnue` soit proche de 0.

**À faire une fois :** requêtes 4 et 5 de `sql/03_controles_et_analyses.sql`, puis corrigez `STATUTS_EXCLUS` et `SIEGES_PAR_TYPE` dans `00_config` et relancez.

## Étape 7 : Ajouter les clés et contrôler

1. `sql/02_contraintes_gold.sql` : **une seule fois** (une relance échoue, les clés existent déjà).
2. `sql/03_controles_et_analyses.sql` : notez les résultats pour le rapport.
3. Relancez `03_gold` : `nb_vols` ne doit pas changer.

📸 Captures : `qualite_log`, `rejets`, `DESCRIBE HISTORY`, diagramme des relations.

## Étape 8 : Orchestrer (énoncé, partie 5)

1. **Jobs & Pipelines > Create job**. Nom : `Workflow_RetardsTunisair_ETL_Groupe_XX`.
2. Trois tâches de type Notebook :

| Nom de tâche | Notebook | Dépend de |
|---|---|---|
| `Ingestion_Bronze` | `01_bronze` | rien |
| `Transformation_Silver` | `02_silver` | `Ingestion_Bronze` |
| `Aggregation_Gold` | `03_gold` | `Transformation_Silver` |

3. **Job parameters** : `catalog` = `tp_decisionnel_dbx_groupe_xx`.
4. **Schedule** : quotidien, 00:00, fuseau **UTC** (cron `0 0 0 * * ?`).
5. **Notifications** : votre e-mail, case **Failure**.
6. **Run now**. 📸 **Capture 2 : graphe d'exécution, 3 tâches vertes.**
7. **Prouver l'alerte :** mettez un nom de catalogue faux dans le paramètre, lancez, capturez l'e-mail reçu, puis **remettez la bonne valeur**.

`workflow/job.yml` contient la même configuration, pour le rapport ou pour « Edit as YAML ».

> Les vols étant historiques, l'exécution quotidienne met à jour le taux de change et complète la météo. Dites-le avant qu'on vous le demande.

## Étape 9 : Power BI (énoncé, partie 6)

**Connexion**
1. Databricks : **SQL Warehouses > votre entrepôt > Connection details**. Copiez *Server hostname* et *HTTP path*.
2. Power BI Desktop : **Obtenir les données > Databricks**, collez les deux valeurs, mode **Import**.
3. Connexion par compte, ou par jeton personnel (Databricks : **Settings > Developer**). **Ne montrez jamais ce jeton dans une capture.**
4. Chargez `fact_vols`, `dim_date`, `dim_avion`, `dim_statut`, `v_dim_aeroport_depart`, `v_dim_aeroport_arrivee` (pas `dim_aeroport`).

**Relations** (1 vers plusieurs, filtre à sens unique)

| Dimension | Colonne de `fact_vols` |
|---|---|
| `dim_date[date_key]` | `date_key` |
| `v_dim_aeroport_depart[aeroport_key]` | `aeroport_dep_key` |
| `v_dim_aeroport_arrivee[aeroport_key]` | `aeroport_arr_key` |
| `dim_avion[avion_key]` | `avion_key` |
| `dim_statut[statut_key]` | `statut_key` |

📸 **Capture 3 : modèle en étoile.**

**Mesures :** copiez-les une par une depuis `powerbi/mesures.dax`. Format pourcentage pour `Ponctualite 15 min` et `Part exposition avec meteo defavorable`.

**Pages**

| Page | Visuels | Décision visée |
|---|---|---|
| **1. Direction** | 4 cartes (Nb vols, Ponctualité, Retard moyen, Exposition TND), courbe par `annee_mois`, barres par `saison` | Où en est-on ? |
| **2. Opérations** | Top 10 des départs et des arrivées, carte (latitude, longitude), retard moyen par `type_avion` | Quoi corriger d'abord ? |
| **3. Juridique** | Tableau des vols `is_ce261`, exposition selon `is_meteo_defavorable`, curseur **Remplissage** avec `Exposition simulee TND` | Quels dossiers examiner ? |

Ajoutez des segments `annee` et `pays` de départ. 📸 **Capture 4 : chaque page.**

*Sans Power BI :* faites un Dashboard Databricks avec les requêtes 6 et 7.

## Problèmes fréquents

| Symptôme | Solution |
|---|---|
| `FileNotFoundError: Déposez flights.csv` | Nom ou dossier incorrect (étape 4) |
| `Catalog ... not found` | `xx` non remplacé dans `00_config` ou dans le paramètre du job |
| `%run` introuvable | Les 4 notebooks doivent être dans le même dossier |
| « Aucune météo » | API bloquée : secours de l'étape 3 |
| `Table de faits trop petite` | Regardez `silver.rejets` : format de date inattendu ? |
| `type_avion` vide | Format de `AC` différent : adaptez l'expression de `02_silver` |
| Nouveau fichier ignoré | `flights.csv` est déjà en Bronze : voir ci-dessous |

**Repartir de zéro** (supprime les données du pipeline, par exemple après la démo) :

```sql
DROP TABLE IF EXISTS tp_decisionnel_dbx_groupe_xx.bronze.flights_raw;
DROP TABLE IF EXISTS tp_decisionnel_dbx_groupe_xx.bronze.weather_raw;
```

Supprimez aussi `raw_landing/weather/` si la **période des vols change** : le cache ne couvre que l'ancienne. Redéposez `flights.csv`, puis relancez le workflow.

---

# D. Rapport et soutenance

## D1. Plan du rapport

1. Contexte, problème, cible (A1)
2. Sources et hétérogénéité (A2)
3. Architecture Medallion (A3) et **Capture 1**
4. Ingestion Bronze, colonnes techniques
5. Silver : règles de qualité (B4), chiffres de `qualite_log`, enrichissement
6. Gold : étoile (A4), choix (B2), optimisation
7. Orchestration : **Capture 2**, alerte, planification
8. Tableau de bord : **Captures 3 et 4**, 3 constats chiffrés
9. Limites et hypothèses (B3), perspectives
10. Répartition du travail

## D2. Correspondance avec l'énoncé

| Exigence | Réponse |
|---|---|
| Catalogue, 3 schémas, volume, warehouse | Étape 2 |
| ≥ 1 fait de 1 000 lignes, 2 dimensions | `fact_vols` (contrôlé par `02_silver`), 4 dimensions |
| Sources hétérogènes | 2 CSV + 2 API |
| Source avec défauts | Anomalies injectées, documentées |
| 3 colonnes techniques | Toutes les tables `*_raw` |
| DateKey STRING → DATE | `jour_valide` dans `00_config` |
| Doublons, nulls, enrichissement | `02_silver` |
| Dimensions, fait, relations | `03_gold` + `02_contraintes_gold.sql` |
| 3 tâches, alerte, 00:00 UTC | Étape 8 |
| Mesures et schéma en étoile | Étape 9 |

## D3. Questions probables

| Question | Réponse courte |
|---|---|
| Pourquoi trois couches ? | Brut rejouable, propre et fiable, prêt pour l'analyse |
| Que se passe-t-il si on relance ? | Bronze ignore les fichiers connus, Silver remplace, Gold fusionne : pas de doublons |
| Pourquoi `NULL` et pas 0 pour le retard ? | 0 signifie « à l'heure » ; la consigne vise les montants, mis à 0.0 |
| Vos clés étrangères sont-elles vérifiées ? | Non par Unity Catalog ; oui par les contrôles de `03_gold` |
| L'exposition est-elle le coût réel ? | Non, un maximum estimé : tous les passagers ne réclament pas et les passagers sont estimés |
| La météo cause-t-elle les retards ? | On mesure une coïncidence journalière, pas une cause |
| Pourquoi le taux du jour pour 2016-2018 ? | L'API gratuite ne fournit que le taux courant ; on valorise au taux d'aujourd'hui |
| Pourquoi planifier sur des données historiques ? | Taux, météo manquante, et pipeline prêt pour un flux récent |

## D4. Liste finale

- [ ] `xx` remplacé partout, aucune donnée `--demo` restante
- [ ] Statuts et types d'avion confirmés
- [ ] Signification de `target` discutée dans le rapport
- [ ] Workflow vert, planifié, alerte prouvée
- [ ] 4 captures prises, sans jeton ni e-mail visibles
- [ ] 3 constats chiffrés tirés du tableau de bord
- [ ] Hypothèses et anomalies injectées mentionnées
- [ ] Statut de la réforme du CE 261 vérifié sur EUR-Lex (une mention d'une réforme en 2026 n'a pas pu être confirmée)
