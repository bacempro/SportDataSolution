# POC Avantages Sportifs — Sport Data Solution

Pipeline de données de bout en bout pour un système d'avantages sportifs en entreprise : ingestion, génération de données d'activité, CDC temps réel, ETL, qualité des données, calcul d'éligibilité et dashboarding.

## Contexte

Sport Data Solution souhaite récompenser les salariés qui pratiquent une activité sportive régulière via deux avantages :

- **Prime sportive** — 5 % du salaire annuel brut pour les salariés qui se rendent au bureau en mode sportif (vélo, course, marche, trottinette) avec validation de distance via Google Maps.
- **5 journées bien-être** — pour les salariés ayant ≥ 15 activités physiques par an.

Ce POC implémente le pipeline complet : de la donnée brute (fichiers RH + sport) jusqu'au dashboard Power BI, en passant par la génération de données d'activité, le streaming CDC, les notifications Slack temps réel, et le calcul d'impact financier. Tous les paramètres sont configurables (`config/benefit_params.yml`) et l'historique est rejouable.

## Architecture

```
┌─────────────────┐    ┌──────────────┐    ┌──────────────────┐
│  Fichiers Excel │    │  Génération  │    │   drip_insert    │
│  (RH + Sport)   │    │  d'activités │    │   (démo live)    │
└───────┬─────────┘    └──────┬───────┘    └────────┬─────────┘
        │                     │                     │
        ▼                     ▼                     │
┌─────────────────────────────────────────┐         │
│            PostgreSQL                   │◄────────┘
│  employees │ sport_declared │ activity_ │
│            │                │ events    │
└──────┬─────┴────────────────┴───┬───────┘
       │                          │
       │                   WAL (logical)
       │                          │
       │                          ▼
       │                  ┌───────────────┐
       │                  │   Debezium    │
       │                  │ (CDC capture) │
       │                  └───────┬───────┘
       │                          │
       │                          ▼
       │                  ┌───────────────┐     ┌─────────────┐
       │                  │   Redpanda    │────▶│ Slack       │
       │                  │ (Kafka topic) │     │ Consumer    │
       │                  └───────┬───────┘     └─────────────┘
       │                          │
       │                          ▼
       │                  ┌───────────────┐
       │                  │  Spark ETL    │
       │                  │  (batch)      │
       │                  └───┬───────┬───┘
       │                      │       │
       │                      ▼       ▼
       │              ┌────────┐  ┌────────────────┐
       │              │ Delta  │  │ PostgreSQL     │
       │              │ Lake   │  │ staging_       │
       │              │(bronze)│  │ activity       │
       │              └────────┘  └───────┬────────┘
       │                                  │
       └──────────────────┬───────────────┘
                          │
                          ▼
                  ┌───────────────┐
                  │  dbt-postgres │
                  │  (modèles)   │
                  └───────┬───────┘
                          │
                          ▼
                  ┌───────────────┐
                  │  Power BI     │
                  │  (dashboard)  │
                  └───────────────┘
```

**Orchestration :** Apache Airflow pilote l'ensemble via 4 DAGs. Les tâches Spark et dbt s'exécutent dans des conteneurs éphémères lancés par `DockerOperator`.

**Qualité des données :** deux couches complémentaires — Great Expectations (couche brute : `activity_events`) et dbt tests (couche analytique : modèles marts).

## Stack technique

| Outil | Rôle |
|-------|------|
| Python 3.x | Scripts d'ingestion, génération, consommation Kafka |
| Docker + Docker Compose | Stack locale complète (10+ services) |
| Apache Airflow 2.9.3 | Orchestration des DAGs (+ DockerOperator pour Spark et dbt) |
| PostgreSQL | Base relationnelle : référentiels, activités, staging, marts |
| Redpanda | Broker Kafka-compatible (sans ZooKeeper, sans JVM) |
| Debezium 3.0 | CDC — capture les INSERTs sur `activity_events` via le WAL PostgreSQL |
| Apache Spark 3.5.1 | ETL batch : lecture Redpanda → écriture Delta Lake + staging PostgreSQL |
| Delta Lake 3.2.0 | Couche bronze immuable et rejouable (historique CDC) |
| dbt-postgres | Modèles SQL : éligibilité, impact financier, KPIs |
| Great Expectations | Suite de qualité sur les données brutes (11 expectations) |
| Google Maps API | Validation des distances domicile→bureau par mode de transport |
| Slack API | Notifications temps réel (un message par activité) |
| Power BI | Dashboard KPIs |

## Structure du projet

```
SportDataSolution/
├── .env.example                    # Template des variables d'environnement
├── .gitignore
├── docker-compose.yml              # Stack complète (PostgreSQL, Redpanda, Spark, Airflow, Debezium, Slack consumer)
├── download_jars.ps1               # Téléchargement des JARs Spark depuis Maven Central
├── requirements.txt                # Dépendances Python (Airflow)
├── config/
│   ├── benefit_params.yml          # Paramètres des avantages (taux, seuils, modes de transport)
│   └── debezium/
│       └── activity_connector.json # Config Debezium (gitignored — contient les credentials DB)
├── dags/                           # DAGs Airflow
│   ├── referential_ingestion.py    # Ingestion HR + sport + validation des trajets
│   ├── generate_activities.py      # Génération des données d'activité
│   ├── data_quality_dag.py         # Gate Great Expectations (couche brute)
│   └── etl_pipeline_dag.py         # Pipeline complet (GE → Spark → dbt run → dbt test)
├── dbt/                            # Projet dbt-postgres
│   ├── models/staging/             # Vue staging (stg_activity)
│   ├── models/marts/               # 6 modèles : eligibility, financial_impact, kpi_*
│   └── tests/                      # 3 tests singuliers (non-negative checks)
├── docker/                         # Dockerfiles (airflow, dbt, postgres, slack_consumer, spark)
├── scripts/
│   ├── etl/spark_etl.py            # Spark ETL : Redpanda → Delta Lake → PostgreSQL
│   ├── generation/                 # Génération d'activités synthétiques
│   ├── ingestion/                  # Ingestion Excel + validation commute + DDL staging
│   ├── kafka/                      # Consumer Slack + script drip (démo live)
│   └── quality/                    # Scripts Great Expectations (init, suite, checkpoint)
├── spark/jars/                     # JARs Spark (gitignored — téléchargeables via download_jars.ps1)
├── data/delta_lake/                # Delta Lake bronze (gitignored — généré au premier ETL)
└── tests/great_expectations/       # Config GE, checkpoints, suites d'expectations
```

## Prérequis

- **Docker Desktop** (avec Docker Compose v2)
- **Python 3.10+** (Miniconda ou venv)
- **Clé API Google Maps** (Distance Matrix API activée)
- **App Slack** avec un bot token (`chat:write` scope) et un channel ID
- **PowerShell** (Windows) pour le script de téléchargement des JARs

## Installation et lancement

### 1. Cloner le repo et configurer l'environnement

```powershell
git clone https://github.com/<votre-username>/SportDataSolution.git
cd SportDataSolution

# Créer le fichier .env à partir du template
Copy-Item .env.example .env
# Éditer .env : renseigner les mots de passe, clés Fernet, Google Maps API key,
# Slack bot token, channel ID, et HOST_PROJECT_DIR (chemin absolu vers SportDataSolution/)
```

### 2. Placer les données brutes

Copier les fichiers Excel dans `raw_data/` :
```
raw_data/Données+RH.xlsx
raw_data/Données+Sportive.xlsx
```

### 3. Télécharger les JARs Spark

```powershell
.\download_jars.ps1
```

Cela télécharge 7 JARs (Delta Lake, Kafka, JDBC) dans `spark/jars/`.

### 4. Construire les images et lancer la stack

```powershell
# Construire les images custom (Airflow, Spark, dbt, Slack consumer)
docker compose build

# Lancer la stack complète
docker compose up -d
```

Vérifier que tous les services sont sains :
```powershell
docker compose ps
```

Services attendus : `postgres`, `redpanda`, `redpanda-console`, `spark-master`, `spark-worker`, `airflow-webserver`, `airflow-scheduler`, `kafka-connect`, `slack-consumer`.

### 5. Construire l'image dbt

```powershell
docker build -t sportdata-dbt:latest .\docker\dbt
```

### 6. Créer la table staging

```powershell
# Appliquer le DDL staging_activity (une seule fois)
docker exec -i sportdata_postgres psql -U sportdata_user -d sportdata -f - < scripts/ingestion/create_staging.sql
```

### 7. Enregistrer le connecteur Debezium

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8083/connectors" `
  -ContentType "application/json" `
  -Body (Get-Content config/debezium/activity_connector.json -Raw)
```

Vérifier :
```powershell
Invoke-RestMethod http://localhost:8083/connectors/activity-connector/status
```

### 8. Exécuter les DAGs dans Airflow

Accéder à l'interface Airflow : [http://localhost:8080](http://localhost:8080)

Exécuter les DAGs dans cet ordre :

1. **`referential_ingestion`** — charge les fichiers Excel + valide les distances
2. **`generate_activities`** — génère 12 mois d'activités synthétiques
3. **`etl_pipeline`** — chaîne complète : GE checkpoint → Spark ETL → dbt run → dbt test

## Recomputation (rejouabilité)

L'ensemble du pipeline est config-driven. Pour recalculer les avantages avec de nouveaux paramètres :

1. Modifier `config/benefit_params.yml` (taux, seuils, etc.)
2. Relancer le DAG `etl_pipeline` dans Airflow
3. Les modèles dbt recalculent automatiquement l'éligibilité et l'impact financier
4. Rafraîchir le dashboard Power BI

La couche Delta Lake conserve l'historique complet des événements CDC, ce qui permet de reconstruire intégralement le staging et les marts à tout moment.

## Démo live

Pour simuler des activités en temps réel (démo) :

```powershell
python scripts/kafka/drip_insert.py
```

Ce script insère des activités une par une dans `activity_events`. Debezium capture chaque INSERT via le WAL, publie sur Redpanda, et le Slack consumer envoie immédiatement une notification formatée dans le channel Slack.

## Qualité des données

La qualité est assurée sur deux couches :

**Couche brute (Great Expectations)** — gate dans le DAG `etl_pipeline`, exécutée avant Spark. 11 expectations sur `activity_events` : pas de distances négatives, dates valides, IDs référencés, champs obligatoires présents, types de sport dans l'enum autorisé.

**Couche analytique (dbt tests)** — exécutée après `dbt run`. Tests génériques (`not_null`, `unique`, `relationships`) + 3 tests singuliers (montants non négatifs) sur les modèles marts.

Si le checkpoint GE échoue, le DAG s'arrête — Spark et dbt ne s'exécutent jamais sur des données invalides.

## Sécurité

- **Données RH sensibles** : `raw_data/` est gitignored — les fichiers Excel ne sont jamais commités.
- **Secrets** : `.env` et `dbt/profiles.yml` sont gitignored. Seul `.env.example` est versionné (sans valeurs réelles).
- **Credentials Debezium** : `config/debezium/*.json` est gitignored.
- **Delta Lake et JARs** : gitignored (données générées / binaires téléchargeables).
- **PostgreSQL** : `wal_level=logical` activé pour le CDC. Le port hôte est `5433` (pas le port par défaut) pour éviter les conflits.

## Améliorations possibles

- Connexion à l'API Strava réelle (remplacement des données synthétiques)
- Alertes SMTP et callbacks Slack on-failure dans Airflow
- SCD Type-2 pour l'historisation des données référentielles
- Prometheus + Grafana pour le monitoring des services
- dbt Cloud pour l'orchestration et la documentation automatique
- Tests d'intégration automatisés (CI/CD)
