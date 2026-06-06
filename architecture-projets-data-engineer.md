# Architecture technique complète — 10 projets portfolio Data Engineer

> Document de référence pour la conception et la réalisation. Chaque projet inclut : objectif, diagramme d'architecture, composants détaillés, stack précise, flux de données, défis techniques et points à valoriser auprès des recruteurs.

---

## Principes transversaux (à appliquer sur TOUS les projets)

Avant de détailler, voici les standards qui transforment un projet « scolaire » en projet « production-grade ». Appliquez-les systématiquement, ce sont eux qui impressionnent réellement.

- **Reproductibilité** : tout démarre avec `docker compose up` ou `make up`. Un recruteur doit pouvoir cloner et lancer en 5 minutes.
- **Idempotence** : relancer un pipeline ne duplique jamais les données (clés naturelles, `MERGE`, upserts).
- **Configuration externalisée** : aucune valeur en dur, tout en variables d'environnement / fichiers `.env` / secrets manager.
- **Observabilité** : logs structurés (JSON), métriques exposées, alerting.
- **Tests** : tests unitaires sur la logique de transformation, tests d'intégration sur le pipeline, tests de qualité sur les données.
- **Documentation** : README avec diagramme d'architecture, instructions de lancement, décisions techniques (ADR — Architecture Decision Records).
- **CI/CD** : au minimum un linter + tests automatiques sur chaque push.

---

## Projet 1 — Pipeline temps réel de bout en bout (projet phare)

### Objectif & cas d'usage
Tracker en temps réel des événements utilisateur sur une plateforme e-commerce (clics, ajouts panier, achats, recherches), calculer des agrégats glissants (top produits, taux de conversion par fenêtre de 5 min) et détecter des anomalies (pic de paniers abandonnés, fraude potentielle).

### Diagramme d'architecture

```mermaid
flowchart LR
    A[Event Generator<br/>Python / Faker] -->|JSON events| B[Kafka<br/>topic: raw-events]
    B --> C[Flink / Spark<br/>Structured Streaming]
    C -->|agrégats fenêtrés| D[Kafka<br/>topic: aggregates]
    C -->|données enrichies| E[(ClickHouse<br/>tables MergeTree)]
    C -->|anomalies| F[Kafka<br/>topic: alerts]
    D --> E
    F --> G[Alert Service<br/>Slack / Email]
    E --> H[Grafana<br/>dashboards live]
    B --> I[Schema Registry<br/>Avro / Protobuf]
    C --> I
```

### Composants détaillés

1. **Producteur d'événements** : script Python générant un flux réaliste (Faker + distribution pondérée des événements) pour simuler le trafic. Sérialisation Avro avec Schema Registry pour garantir la compatibilité de schéma.
2. **Apache Kafka** : bus d'événements central. Topics partitionnés par `user_id` pour préserver l'ordre par utilisateur. Rétention configurée, réplication ≥ 2.
3. **Moteur de traitement (Flink recommandé, sinon Spark Structured Streaming)** :
   - Lectures avec gestion de l'offset (checkpoints).
   - Fenêtres glissantes et tumbling windows pour les agrégats.
   - Watermarks pour gérer les événements en retard (late data).
   - Garantie **exactly-once** via checkpointing + sinks transactionnels.
4. **ClickHouse** : base analytique colonne ultra-rapide pour les requêtes temps réel sur les dashboards. Tables `MergeTree` avec partitionnement par jour.
5. **Grafana** : dashboards live branchés sur ClickHouse, rafraîchissement toutes les secondes.
6. **Service d'alerte** : consumer Kafka sur le topic `alerts` qui pousse vers Slack/email.

### Stack technique
- Kafka (Confluent ou Redpanda pour la simplicité), Schema Registry
- Apache Flink (Java/Scala/PyFlink) ou Spark Structured Streaming (PySpark)
- ClickHouse, Grafana
- Docker Compose pour l'orchestration locale, Kubernetes en bonus
- Avro / Protobuf

### Flux de données (étape par étape)
1. Le générateur émet ~1000 événements/sec sérialisés en Avro vers `raw-events`.
2. Flink consomme, valide le schéma, enrichit (jointure avec un référentiel produits en cache/broadcast state).
3. Calcul des agrégats fenêtrés et détection d'anomalies (seuils statistiques ou Z-score glissant).
4. Écriture des résultats dans ClickHouse + republication des alertes sur Kafka.
5. Grafana lit ClickHouse et affiche les métriques en quasi temps réel.

### Défis techniques & solutions
- **Late data / out-of-order** → watermarks + fenêtres avec allowed lateness.
- **Exactly-once end-to-end** → checkpointing Flink + sink idempotent (ClickHouse via insertion déduplicée, ou transactions Kafka).
- **Backpressure** → dimensionnement du parallélisme, monitoring du lag consumer.
- **Évolution de schéma** → Schema Registry avec compatibilité backward.

### À valoriser auprès des recruteurs
Streaming, exactly-once, gestion du temps (event-time vs processing-time), backpressure, schema evolution. C'est le projet qui prouve un niveau au-dessus de la moyenne.

---

## Projet 2 — Plateforme ELT moderne complète (Modern Data Stack)

### Objectif & cas d'usage
Pipeline batch analytique de bout en bout : ingérer des données de plusieurs sources (base de production, API tierce, fichiers), les charger dans un data warehouse cloud, les transformer en modèles analytiques (étoile/flocon) et les exposer pour le reporting.

### Diagramme d'architecture

```mermaid
flowchart TB
    subgraph Sources
        S1[(PostgreSQL<br/>app prod)]
        S2[API REST<br/>tierce]
        S3[Fichiers CSV/JSON<br/>S3]
    end
    S1 & S2 & S3 -->|EL| ING[Airbyte / Fivetran<br/>ou ingestion custom]
    ING -->|raw / landing| DW[(Snowflake / BigQuery<br/>schéma RAW)]
    DW --> DBT[dbt<br/>staging → marts]
    DBT -->|schéma ANALYTICS| DW2[(Warehouse<br/>modèles étoile)]
    DW2 --> BI[Metabase / Superset<br/>dashboards]
    ORCH[Airflow / Dagster] -.orchestre.-> ING
    ORCH -.orchestre.-> DBT
    DBT --> DOC[dbt docs<br/>lineage + tests]
```

### Composants détaillés
1. **Ingestion (EL)** : Airbyte (open-source) ou connecteurs custom Python pour extraire et charger les données brutes telles quelles dans le schéma `RAW`.
2. **Data Warehouse** : Snowflake, BigQuery ou DuckDB/Postgres en local pour un projet sans coût.
3. **Transformation (T)** : dbt organise la logique en couches :
   - `staging` : nettoyage, renommage, typage (1 modèle par table source).
   - `intermediate` : logique métier réutilisable.
   - `marts` : tables finales (dimensions + faits) en schéma étoile.
4. **Orchestration** : Airflow ou Dagster déclenche l'ingestion puis dbt, avec gestion des dépendances et des retries.
5. **Restitution** : Metabase ou Superset pour les dashboards.

### Stack technique
- Airbyte, dbt-core
- Snowflake / BigQuery (ou DuckDB + dbt-duckdb gratuit)
- Apache Airflow ou Dagster
- Metabase / Apache Superset
- Docker Compose

### Flux de données
1. Airflow déclenche les jobs Airbyte (sync incrémentale).
2. Données brutes chargées dans `RAW`.
3. Airflow lance `dbt run` puis `dbt test`.
4. dbt construit staging → intermediate → marts.
5. Les dashboards lisent les marts.

### Défis techniques & solutions
- **Incrémental vs full refresh** → modèles dbt incrémentaux avec stratégie `merge`.
- **Qualité** → tests dbt natifs (`unique`, `not_null`, `relationships`, `accepted_values`) + tests custom.
- **Lineage** → `dbt docs generate` produit un graphe de dépendances visuel.
- **SCD (Slowly Changing Dimensions)** → snapshots dbt type 2.

### À valoriser
C'est LA stack du métier. Montrez un projet dbt propre avec tests, documentation auto-générée, modèles incrémentaux et snapshots SCD2.

---

## Projet 3 — Architecture Lakehouse (médaillon Bronze/Silver/Gold)

### Objectif & cas d'usage
Construire un data lake transactionnel (ACID) sur stockage objet avec raffinement progressif des données en trois couches, démontrant les formats de table ouverts modernes.

### Diagramme d'architecture

```mermaid
flowchart LR
    SRC[Sources<br/>batch + streaming] --> BRONZE
    subgraph Lakehouse [Object Storage - S3 / MinIO]
        BRONZE[Bronze<br/>données brutes<br/>Delta / Iceberg]
        SILVER[Silver<br/>nettoyé + conformé]
        GOLD[Gold<br/>agrégats métier]
    end
    BRONZE -->|nettoyage + dédup| SILVER
    SILVER -->|agrégation + jointures| GOLD
    SPARK[Spark / Trino] -.lit & écrit.-> Lakehouse
    GOLD --> CONS[BI / ML / API]
    CAT[Catalog<br/>Hive Metastore / Glue / Nessie] -.métadonnées.-> Lakehouse
```

### Composants détaillés
1. **Stockage objet** : S3 (ou MinIO en local, gratuit et compatible S3).
2. **Format de table** : Delta Lake ou Apache Iceberg — apportent ACID, time travel, schema evolution, et `MERGE`.
3. **Couche Bronze** : ingestion brute, append-only, conservation de l'historique complet.
4. **Couche Silver** : déduplication, typage, application des contraintes de qualité, conformité (CDC merge).
5. **Couche Gold** : tables agrégées prêtes pour la consommation (BI, features ML).
6. **Moteur** : Spark pour le traitement, Trino/Presto pour les requêtes interactives.
7. **Catalogue** : Hive Metastore, AWS Glue ou Nessie (versioning type Git des données).

### Stack technique
- Apache Spark (PySpark), Delta Lake ou Iceberg
- MinIO (local) ou S3
- Trino pour les requêtes
- Nessie / Hive Metastore

### Flux de données
1. Ingestion brute → Bronze (append).
2. Job Spark : Bronze → Silver avec `MERGE` (déduplication, CDC).
3. Job Spark : Silver → Gold (agrégats, modèles dimensionnels).
4. Trino interroge Gold pour la BI.

### Défis techniques & solutions
- **Petits fichiers (small files problem)** → compaction (`OPTIMIZE`, `VACUUM`).
- **Schema evolution** → géré nativement par Delta/Iceberg.
- **Time travel** → requêtes sur versions antérieures pour audit/rollback.
- **Partitionnement** → par date + Z-ordering (Delta) pour la performance.

### À valoriser
Maîtrise des formats ouverts, architecture médaillon, ACID sur data lake, compaction et optimisation. Sujet très demandé.

---

## Projet 4 — Framework de qualité et observabilité des données

### Objectif & cas d'usage
Mettre en place une couche transversale de contrôle qualité et de monitoring qui valide les données à chaque étape et alerte en cas de dérive. C'est ce qui distingue la maturité « senior ».

### Diagramme d'architecture

```mermaid
flowchart TB
    PIPE[Pipelines de données] --> GE[Great Expectations / Soda<br/>validation]
    GE -->|pass| OK[Données promues]
    GE -->|fail| QUAR[Quarantaine<br/>+ alerte]
    GE --> METRICS[(Store de métriques<br/>qualité)]
    METRICS --> DASH[Dashboard qualité<br/>fraîcheur / volume / schéma]
    CONTRACT[Data Contracts<br/>YAML] -.définit attentes.-> GE
    QUAR --> ALERT[Slack / PagerDuty]
    DASH --> ANOM[Détection de dérive<br/>volume / distribution]
```

### Composants détaillés
1. **Data contracts** : définition formelle (YAML/JSON Schema) des attentes par dataset (schéma, contraintes, SLA de fraîcheur).
2. **Moteur de validation** : Great Expectations ou Soda Core — exécute les checks (`not_null`, plages de valeurs, unicité, cardinalité, distributions).
3. **Gestion des échecs** : quarantaine des données invalides + alerting au lieu de polluer l'aval.
4. **Métriques qualité** : stockage historisé des résultats (fraîcheur, volume, % de nulls, drift).
5. **Détection de dérive** : comparaison statistique des distributions vs baseline (PSI, KS-test).
6. **Dashboard** : visualisation de la santé des données dans le temps.

### Stack technique
- Great Expectations ou Soda Core
- Données contracts en YAML
- Stockage métriques (Postgres / table dédiée)
- Grafana / Streamlit pour le dashboard
- Intégration dans Airflow/dbt

### Flux de données
1. À chaque run, les checks sont exécutés sur les datasets.
2. Échec → quarantaine + alerte ; succès → promotion.
3. Métriques enregistrées et comparées aux baselines.
4. Dérive détectée → alerte.

### Défis techniques & solutions
- **Faux positifs** → seuils adaptatifs, fenêtres de tolérance.
- **Performance des checks** → échantillonnage sur gros volumes.
- **Intégration pipeline** → checks comme tâches bloquantes dans le DAG (circuit breaker).

### À valoriser
Très rare dans les portfolios juniors. Démontre une vision « fiabilité » et la compréhension que les pipelines cassent silencieusement sans observabilité.

---

## Projet 5 — Infrastructure-as-Code + CI/CD pour pipelines (DataOps)

### Objectif & cas d'usage
Provisionner toute l'infrastructure data avec du code versionné et automatiser le déploiement des pipelines sur plusieurs environnements, en traitant les données comme du vrai logiciel.

### Diagramme d'architecture

```mermaid
flowchart LR
    DEV[Développeur] -->|git push| REPO[Git Repo]
    REPO --> CI[CI - GitHub Actions<br/>lint + tests + build]
    CI -->|plan| TF[Terraform<br/>plan / apply]
    TF --> CLOUD[Infra Cloud<br/>warehouse, buckets, IAM]
    CI -->|deploy| ENVS
    subgraph ENVS [Environnements]
        D[dev]
        ST[staging]
        PR[prod]
    end
    CI --> IMG[Docker Images<br/>registry]
    IMG --> ENVS
    ENVS --> MON[Monitoring<br/>+ rollback]
```

### Composants détaillés
1. **Terraform** : provisionne warehouse, buckets, rôles IAM, ressources de calcul — tout en code, versionné, avec state distant.
2. **CI/CD (GitHub Actions / GitLab CI)** : lint (ruff/sqlfluff), tests, build d'images Docker, déploiement multi-environnement.
3. **Environnements isolés** : dev / staging / prod avec promotion progressive.
4. **Conteneurisation** : images Docker des jobs publiées dans un registry.
5. **Stratégie de déploiement** : déploiement automatique en dev, validation manuelle en prod, rollback possible.

### Stack technique
- Terraform (modules réutilisables)
- GitHub Actions ou GitLab CI
- Docker + registry (GHCR, ECR)
- pre-commit, ruff, sqlfluff
- Optionnel : Kubernetes + Helm

### Flux de données (ici, flux de déploiement)
1. Push → déclenchement CI.
2. Lint + tests unitaires/intégration.
3. `terraform plan` (revue) puis `apply`.
4. Build + push des images.
5. Déploiement par environnement avec gates de validation.

### Défis techniques & solutions
- **Gestion du state Terraform** → backend distant (S3 + DynamoDB lock).
- **Secrets** → secrets manager, jamais dans le repo.
- **Drift d'infrastructure** → `terraform plan` régulier en CI.
- **Parité des environnements** → modules paramétrés par variables.

### À valoriser
Rigueur d'ingénierie logicielle appliquée aux données. Différenciateur fort car souvent négligé par les Data Engineers.

---

## Projet 6 — Pipeline Change Data Capture (CDC)

### Objectif & cas d'usage
Répliquer en quasi temps réel les changements d'une base transactionnelle (insert/update/delete) vers un entrepôt analytique, sans surcharger la base source, en capturant directement le journal de transactions.

### Diagramme d'architecture

```mermaid
flowchart LR
    APP[Application] -->|writes| PG[(PostgreSQL<br/>WAL activé)]
    PG -->|logical replication| DBZ[Debezium<br/>connector]
    DBZ -->|change events| KC[Kafka Connect]
    KC --> KAFKA[Kafka<br/>topics par table]
    KAFKA --> SINK[Sink connector<br/>ou job Spark]
    SINK -->|MERGE / upsert| DW[(Data Warehouse<br/>tables répliquées)]
    SR[Schema Registry] -.schémas.-> KC
    SINK --> SILVER[Couche Silver<br/>état courant matérialisé]
```

### Composants détaillés
1. **Base source** : PostgreSQL avec WAL (Write-Ahead Log) et réplication logique activée.
2. **Debezium** : lit le WAL et émet un événement par changement (avec `before`/`after`).
3. **Kafka Connect + Kafka** : transport des change events, un topic par table.
4. **Sink** : job (Spark/connector) qui applique les changements en `MERGE`/upsert dans le warehouse pour matérialiser l'état courant.
5. **Schema Registry** : gère l'évolution des schémas des tables.

### Stack technique
- PostgreSQL (logical replication)
- Debezium, Kafka Connect, Kafka
- Schema Registry
- Spark ou JDBC sink connector
- Cible : Snowflake / Delta / Postgres analytique

### Flux de données
1. L'app écrit dans Postgres → WAL.
2. Debezium capture le changement → événement Kafka.
3. Le sink consomme et applique l'upsert dans la cible.
4. Une vue/table matérialise l'état courant + historique des changements.

### Défis techniques & solutions
- **Ordre des événements** → partitionnement Kafka par clé primaire.
- **Deletes** → tombstones, soft-delete dans la cible.
- **Snapshot initial** → Debezium fait un snapshot puis bascule en streaming.
- **Exactly-once** → upsert idempotent côté sink.

### À valoriser
Sujet technique pointu et très demandé. Démontre la compréhension fine de la réplication, du WAL et de la cohérence des données.

---

## Projet 7 — Feature Store / pipeline ML (pont Data Engineering ↔ ML)

### Objectif & cas d'usage
Construire le pipeline qui calcule, stocke et sert des features pour des modèles ML, en garantissant la cohérence entre les features d'entraînement (offline) et celles de production (online) — un enjeu majeur du MLOps.

### Diagramme d'architecture

```mermaid
flowchart TB
    SRC[Sources<br/>events + batch] --> FE[Feature Engineering<br/>Spark / dbt]
    FE --> FS[Feature Store - Feast]
    FS --> OFF[(Offline Store<br/>Parquet / warehouse)]
    FS --> ON[(Online Store<br/>Redis / DynamoDB)]
    OFF -->|training set<br/>point-in-time| TRAIN[Entraînement modèle]
    ON -->|low latency| SERVE[API d'inférence]
    TRAIN --> MODEL[Modèle versionné]
    MODEL --> SERVE
    ORCH[Airflow] -.matérialise.-> FS
```

### Composants détaillés
1. **Feature engineering** : calcul des features (agrégats, fenêtres) via Spark ou dbt.
2. **Feature Store (Feast)** : registre central des définitions de features.
3. **Offline store** : pour générer les datasets d'entraînement avec jointure **point-in-time** (évite le data leakage).
4. **Online store (Redis/DynamoDB)** : sert les features avec une latence < 10 ms pour l'inférence.
5. **Matérialisation** : Airflow pousse régulièrement les features de l'offline vers l'online.
6. **API d'inférence** : récupère les features online + applique le modèle.

### Stack technique
- Feast
- Spark / dbt pour le feature engineering
- Redis (online), Parquet/warehouse (offline)
- Airflow pour la matérialisation
- FastAPI pour l'inférence

### Flux de données
1. Calcul des features depuis les sources.
2. Enregistrement dans l'offline store.
3. Génération du training set avec jointure point-in-time.
4. Matérialisation vers l'online store.
5. L'API d'inférence lit les features online en temps réel.

### Défis techniques & solutions
- **Train/serve skew** → mêmes définitions de features offline et online (résolu par le feature store).
- **Data leakage** → jointures point-in-time correctes.
- **Fraîcheur online** → matérialisation fréquente + features streaming.

### À valoriser
Polyvalence DE/ML, compréhension du MLOps, du train/serve skew et du point-in-time correctness. Très pertinent à l'ère de l'IA.

---

## Projet 8 — FinOps / optimisation des coûts d'une plateforme data

### Objectif & cas d'usage
Analyser, monitorer et réduire le coût d'une plateforme data (compute, stockage, requêtes) avec des résultats chiffrés avant/après. Rare et très apprécié des managers.

### Diagramme d'architecture

```mermaid
flowchart LR
    LOGS[Logs de requêtes<br/>+ facturation cloud] --> COLLECT[Collecteur<br/>billing API / query history]
    COLLECT --> STORE[(Store de coûts<br/>par requête / job / table)]
    STORE --> ANALYSE[Analyse<br/>top coûteux, gaspillage]
    ANALYSE --> RECO[Recommandations<br/>partitionnement, clustering,<br/>tables inutilisées]
    RECO --> ACTION[Optimisations<br/>appliquées]
    ACTION --> COMPARE[Mesure avant/après]
    STORE --> DASH[Dashboard FinOps<br/>coût par équipe / pipeline]
```

### Composants détaillés
1. **Collecte** : extraction de l'historique des requêtes (BigQuery `INFORMATION_SCHEMA`, Snowflake `QUERY_HISTORY`) et des données de facturation.
2. **Attribution** : rattachement des coûts par requête, job, table, équipe (tagging).
3. **Analyse** : identification des requêtes les plus coûteuses, des full scans, des tables jamais lues, du compute sur-dimensionné.
4. **Recommandations** : partitionnement, clustering, matérialisation, suppression de l'inutile, redimensionnement des warehouses.
5. **Mesure d'impact** : comparaison chiffrée avant/après chaque optimisation.
6. **Dashboard** : suivi du coût dans le temps par dimension.

### Stack technique
- SQL sur les métadonnées (BigQuery / Snowflake / DuckDB pour simuler)
- Python pour l'analyse
- dbt pour modéliser les coûts
- Streamlit / Grafana pour le dashboard

### Flux de données
1. Collecte quotidienne des coûts et de l'usage.
2. Attribution et stockage historisé.
3. Détection des anomalies et gaspillages.
4. Application des optimisations.
5. Mesure et reporting de l'impact.

### Défis techniques & solutions
- **Attribution précise** → tagging systématique des ressources.
- **ROI des optimisations** → prioriser par coût × fréquence.
- **Régression de performance** → vérifier que l'optimisation ne dégrade pas la latence.

### À valoriser
Parler d'argent économisé attire les décideurs. « J'ai réduit les coûts de requête de X % » est un argument marquant. Peu de juniors raisonnent ainsi.

---

## Projet 9 — Ingestion à grande échelle via API / scraping orchestré

### Objectif & cas d'usage
Collecter de façon robuste et incrémentale des données depuis des APIs externes ou des sites web, en gérant proprement les limites de débit, les erreurs, l'idempotence et l'orchestration.

### Diagramme d'architecture

```mermaid
flowchart TB
    SCHED[Scheduler<br/>Airflow] --> EXTRACT[Extracteur<br/>API / scraper]
    EXTRACT -->|rate limit + retry| API[(APIs / Sites<br/>externes)]
    EXTRACT --> RAW[(Landing zone<br/>S3 / brut + horodaté)]
    RAW --> VALIDATE[Validation<br/>schéma + qualité]
    VALIDATE --> LOAD[Chargement incrémental<br/>warehouse]
    EXTRACT --> STATE[(State store<br/>curseurs / watermarks)]
    STATE -.reprise.-> EXTRACT
    VALIDATE -->|erreurs| DLQ[Dead Letter Queue]
```

### Composants détaillés
1. **Orchestrateur** : Airflow planifie et gère les dépendances, retries, backfills.
2. **Extracteur** : client robuste avec gestion du rate limiting (token bucket), retries avec backoff exponentiel, pagination, authentification.
3. **State store** : conserve les curseurs/watermarks pour l'extraction incrémentale et la reprise.
4. **Landing zone** : stockage brut horodaté (immuable) avant transformation.
5. **Validation** : contrôle de schéma et de qualité avant chargement.
6. **Dead Letter Queue** : isolation des enregistrements en erreur pour retraitement.

### Stack technique
- Python (httpx/requests, tenacity pour les retries)
- Airflow
- S3/MinIO pour la landing zone
- Pydantic pour la validation de schéma
- Warehouse cible

### Flux de données
1. Airflow déclenche l'extraction depuis le dernier watermark.
2. Extraction paginée avec gestion du rate limit.
3. Écriture brute horodatée dans la landing zone.
4. Validation puis chargement incrémental.
5. Mise à jour du watermark ; erreurs → DLQ.

### Défis techniques & solutions
- **Rate limiting** → token bucket + respect des headers `Retry-After`.
- **Reprise après échec** → watermarks persistés + idempotence.
- **Pannes transitoires** → retries avec backoff + jitter.
- **Scraping éthique/légal** → respect du `robots.txt`, throttling (mentionner la conformité).

### À valoriser
Moins original, mais s'il est exécuté proprement (robustesse, idempotence, reprise), il démontre la solidité des fondamentaux. Bon projet « starter » à soigner.

---

## Projet 10 — Gouvernance, catalogue et data lineage

### Objectif & cas d'usage
Mettre en place un catalogue de données centralisé avec traçabilité automatique de la lignée (lineage), documentation, classification des données sensibles et gestion d'accès. Vision « plateforme » et conformité.

### Diagramme d'architecture

```mermaid
flowchart TB
    subgraph Sources de métadonnées
        DB[(Bases & Warehouses)]
        DBT2[dbt]
        AF[Airflow]
        BI2[Outils BI]
    end
    DB & DBT2 & AF & BI2 -->|ingestion métadonnées| CAT[DataHub / OpenMetadata]
    CAT --> LIN[Lineage<br/>colonne à colonne]
    CAT --> GLOSS[Glossaire métier]
    CAT --> CLASS[Classification<br/>PII / sensibilité]
    CAT --> SEARCH[Recherche &<br/>découverte]
    CLASS --> POLICY[Politiques d'accès<br/>+ RGPD]
    CAT --> OWNER[Ownership<br/>data stewards]
```

### Composants détaillés
1. **Catalogue (DataHub ou OpenMetadata)** : point central de découverte des données.
2. **Ingestion de métadonnées** : connecteurs qui aspirent automatiquement les métadonnées des bases, dbt, Airflow, BI.
3. **Lineage** : traçabilité automatique des dépendances, idéalement colonne à colonne, de la source au dashboard.
4. **Glossaire métier** : définitions partagées des termes.
5. **Classification** : détection et tagging des données sensibles (PII) pour la conformité RGPD.
6. **Ownership & gouvernance** : data stewards, politiques d'accès.

### Stack technique
- DataHub ou OpenMetadata
- Connecteurs de métadonnées (dbt, Airflow, warehouse)
- Intégration avec le pipeline existant (idéalement réutiliser le projet 2)

### Flux de données (ici, flux de métadonnées)
1. Les connecteurs ingèrent les métadonnées de toutes les sources.
2. Le catalogue construit le lineage automatiquement.
3. Classification des données sensibles.
4. Les utilisateurs recherchent, comprennent et tracent les données.

### Défis techniques & solutions
- **Lineage colonne à colonne** → parsing SQL automatique (intégration dbt).
- **Métadonnées fraîches** → ingestion planifiée régulière.
- **Détection PII** → règles + pattern matching sur les colonnes.

### À valoriser
Vision « plateforme » et conscience de la conformité (RGPD). Pertinent pour les grandes organisations. Se combine idéalement avec le projet 2 pour montrer un écosystème complet.

---

## Recommandation finale de mise en œuvre

Ne réalisez pas les 10 superficiellement. La stratégie gagnante :

1. **Réalisez en profondeur les projets 1, 2, 3 et 4** — ils couvrent streaming, batch moderne, lakehouse et qualité, soit l'essentiel des compétences attendues.
2. **Ajoutez 1 ou 2 projets différenciants** selon le poste visé : projet 6 (CDC) ou 7 (ML) pour un profil technique, projet 8 (FinOps) ou 5 (DataOps) pour un profil orienté plateforme.
3. **Reliez vos projets entre eux** : par exemple, le projet 2 (ELT) alimenté par le projet 6 (CDC), monitoré par le projet 4 (qualité), déployé via le projet 5 (DataOps) et catalogué par le projet 10. Un écosystème cohérent impressionne plus que des projets isolés.
4. **Pour chaque projet** : README soigné avec diagramme, démo (GIF ou vidéo courte), tests, et un paragraphe « décisions techniques & compromis » qui montre votre capacité de raisonnement.

Un seul pipeline temps réel vraiment soigné, reproductible et documenté vaut mieux que dix dépôts inachevés.
