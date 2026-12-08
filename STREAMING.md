# Partie streaming : suivi des vols en quasi temps réel

Le pipeline principal traite l'historique une fois par jour. La partie streaming traite des **événements de vols au fil de leur arrivée** et met à jour, à la minute près, les retards par aéroport et les **alertes CE 261**.

## Ce que ça apporte

| | Pipeline batch | Pipeline streaming |
|---|---|---|
| Question | Combien nous ont coûté les retards sur 2016-2018 ? | Quels vols de la journée dépassent 3 h de retard **maintenant** ? |
| Déclenchement | Chaque jour à 00:00 UTC | À chaque arrivée de nouveaux fichiers |
| Utilisateur | Direction, analyse | Centre de contrôle des opérations, service juridique |
| Résultat | Étoile Gold | `live_kpi_heure`, `live_alertes_ce261`, `live_suivi_flux` |

## Architecture

```mermaid
flowchart LR
    S[20 Simulateur<br/>fichiers JSON] -->|raw_landing/stream/events| B
    B[21 Stream Bronze<br/>Auto Loader] --> BR[(bronze.flight_events_raw)]
    BR --> SI[22 Stream Silver<br/>watermark 2 h + dédoublonnage<br/>+ aéroports + CE 261]
    SI --> SR[(silver.flight_events)]
    SR --> G[23 Gold temps réel]
    G --> K[(gold.live_kpi_heure)]
    G --> A[(gold.live_alertes_ce261)]
    K --> P[Power BI DirectQuery]
    A --> P
```

**Source du flux.** Tunisair ne publie pas de flux temps réel. Le notebook `20_simulateur_flux` **rejoue une journée réelle** des données (par défaut la plus chargée, le 31/08/2018) : il dépose un petit fichier JSON d'événements toutes les 15 secondes. Chaque événement correspond à l'arrivée d'un vol, horodatée à l'arrivée réelle (heure prévue + retard).

## Choix techniques et raisons

| Choix | Pourquoi |
|---|---|
| **Auto Loader** (`cloudFiles`) | Outil cité par l'énoncé pour les « fichiers qui arrivent en continu » ; mémorise les fichiers déjà lus |
| **Déclencheur `availableNow`** | Sur le calcul **serverless** de Free Edition, c'est le seul accepté : les déclencheurs continus ou à intervalle sont refusés ([doc](https://docs.databricks.com/aws/en/compute/serverless/streaming)) |
| **Job déclenché par « File arrival »** | Remplace le flux continu : le job démarre dès que des fichiers arrivent ([doc](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers.html)) |
| **Checkpoints** dans `raw_landing/_checkpoints` | Chaque exécution reprend exactement où la précédente s'était arrêtée, sans perte ni relecture |
| **Schéma imposé + `_rescued_data`** | Une valeur au mauvais type (`"N/A"` au lieu d'un nombre) est conservée à part au lieu de faire échouer le flux |
| **Watermark de 2 h + `dropDuplicatesWithinWatermark`** | Élimine les événements reçus deux fois, et ignore ceux qui arrivent avec plus de 2 h de retard sur le flux |
| **Jointure flux-statique** avec `silver.airports` | Même règle CE 261 que le batch (distance, pays de départ, barème) |
| **Gold recalculée** à partir de Silver | Le volume est petit : un recalcul complet reste juste même en cas de relance |
| **Alertes en `MERGE`** | Une alerte n'est jamais créée deux fois |
| **Mêmes clés que l'étoile** (`date_key`, `aeroport_dep_key`) | Les tables temps réel se relient aux dimensions existantes dans Power BI |

## Anomalies injectées dans le flux

Graine fixe, donc mêmes chiffres à chaque simulation de la même journée :

| Anomalie | Part | Traitement |
|---|---|---|
| Événement renvoyé deux fois | 5 % | Dédoublonnage sur `event_id` |
| Événement livré avec plusieurs heures de retard | 3 % | Écarté par le watermark |
| `retard_min` illisible (`"N/A"`) | 2 % | `_rescued_data`, retard `NULL`, drapeau `is_valeur_rejetee` |
| Code aéroport en minuscules avec espace | 2 % | `upper` + `trim` |

**Résultat attendu pour le 31/08/2018** (testé sur Spark local avec les vraies données) : 168 événements reçus, 4 valeurs illisibles, **157 événements uniques** en Silver, 116 lignes dans `live_kpi_heure`, **17 alertes CE 261**.

---

## Mise en place

**Prérequis :** le pipeline batch a tourné au moins une fois, car le flux utilise `bronze.flights_raw`, `silver.airports` et `silver.exchange_rate`.

### 1. Importer les notebooks
Dans le dossier Databricks du projet (celui qui contient `00_config`), créez un sous-dossier **`streaming`** et importez-y les 5 fichiers de `notebooks/streaming/`. Ils appellent `%run ../00_config` : cette structure de dossiers est obligatoire.

### 2. Tester à la main (sans job)
1. Lancez `20_simulateur_flux` avec `nb_fichiers = 6` et `pause_s = 5` (environ 30 secondes).
2. Puis, dans l'ordre : `21_stream_bronze`, `22_stream_silver`, `23_stream_gold`.
3. `23_stream_gold` affiche le tableau `live_suivi_flux`.
4. Relancez le simulateur (quelques fichiers), puis les 3 notebooks : **seuls les nouveaux fichiers** sont traités.

### 3. Réinitialiser avant la vraie démonstration
`24_reset_flux`, champ `confirmer` = `OUI`. Cela supprime les tables, fichiers et checkpoints du flux seulement.

### 4. Créer le job déclenché par l'arrivée de fichiers
**Jobs & Pipelines > Create job**, nom `Workflow_RetardsTunisair_Streaming_Groupe_02` :

| Tâche | Notebook | Dépend de |
|---|---|---|
| `Stream_Bronze` | `streaming/21_stream_bronze` | rien |
| `Stream_Silver` | `streaming/22_stream_silver` | `Stream_Bronze` |
| `Stream_Gold` | `streaming/23_stream_gold` | `Stream_Silver` |

- **Job parameters :** `catalog` = `tp_decisionnel_dbx_groupe_02`
- **Add trigger > File arrival**, chemin `/Volumes/tp_decisionnel_dbx_groupe_02/bronze/raw_landing/stream/events/`. Options avancées si proposées : *Minimum time between triggers* 60 s ; laissez *Wait after last change* vide (sinon le job attend la fin du simulateur, qui dépose un fichier toutes les 15 s).
- **Notifications :** votre e-mail, en cas d'échec.
- **Max concurrent runs : 1**

`workflow/job_streaming.yml` contient la même configuration.

**Si « File arrival » n'est pas proposé** dans votre espace Free Edition : pendant la simulation, cliquez sur **Run now** toutes les 1 à 2 minutes. Le traitement est identique ; seul le déclenchement est manuel. Dites-le dans le rapport.

### 5. Démonstration
1. Lancez `20_simulateur_flux` avec les valeurs par défaut (40 fichiers, 15 s, soit environ 10 minutes).
2. Ouvrez **Runs** du job streaming : une exécution démarre environ chaque minute. 📸 Capturez **plusieurs exécutions successives**.
3. Exécutez `sql/04_controles_streaming.sql` : bilan, micro-lots, `_rescued_data`, doublons, latence. 📸
4. Dans Power BI, actualisez la page Temps réel. 📸

### 6. Power BI : page « Temps réel »
1. **Obtenir les données > Databricks**, mode **DirectQuery** cette fois. Chargez `gold.live_kpi_heure` et `gold.live_alertes_ce261`.
2. Relations (plusieurs à un, filtre unique) : `live_kpi_heure[date_key]` → `dim_date[date_key]` et `live_kpi_heure[aeroport_dep_key]` → `v_dim_aeroport_depart[aeroport_key]`.
3. Mesures : `powerbi/mesures_streaming.dax`.
4. Visuels : cartes (Vols suivis, Alertes CE 261, Exposition flux TND, Latence, Dernière mise à jour), courbe du retard moyen par `debut_fenetre`, tableau des alertes.
5. Rafraîchissement automatique : sélectionnez la page, **Format > Actualisation de la page**, toutes les 30 secondes (disponible pour les tables DirectQuery dans Power BI Desktop).

Les autres pages restent en mode Import : le modèle devient « composite », ce qui est normal.

---

## Limites à présenter

- **Flux simulé :** une journée historique rejouée, pas un vrai flux Tunisair.
- **Quasi temps réel :** latence de l'ordre de la minute (déclenchement par fichiers), pas de la seconde. Le temps réel strict exige un calcul classique, absent de Free Edition.
- **Un événement par vol :** seulement l'arrivée ; ni départ, ni annonces de retard intermédiaires.
- **Watermark de 2 h :** un compromis. Plus long, moins de pertes mais plus de mémoire et des résultats plus tardifs.
- **Testé :** simulateur et logique Silver/Gold sur Spark local avec les vraies données ; watermark reproduit à la main. **Non testé :** Auto Loader, checkpoints, le flux réel, le job et Power BI DirectQuery, faute d'espace Databricks pour les tests.
