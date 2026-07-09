# TP Final — Data Lake Medallion (Bronze → Silver → Gold)

Pipeline de données complet implémentant l'**architecture Medallion** sur un Data Lake S3-compatible (MinIO), avec ingestion batch depuis PostgreSQL, streaming temps réel via Kafka, et production de KPIs métier avec Apache Spark.

---

## Sommaire

1. [Objectifs](#objectifs)
2. [Architecture](#architecture)
3. [Stack technique](#stack-technique)
4. [Démarrage rapide](#démarrage-rapide)
5. [Structure du projet](#structure-du-projet)
6. [Pipeline — détail des phases](#pipeline--détail-des-phases)
7. [Interfaces Web](#interfaces-web)
8. [Résultats obtenus](#résultats-obtenus)
9. [Captures d'écran](#captures-décran)

---

## Objectifs

Ce projet met en œuvre un pipeline **Data Engineering de bout en bout**, de l'ingestion brute à la production d'indicateurs métier exploitables :

- **Ingérer** des données batch depuis une base relationnelle (PostgreSQL / Northwind)
- **Stocker** les données dans un Data Lake structuré en couches (MinIO)
- **Transformer** avec Apache Spark (nettoyage, modèle dimensionnel)
- **Ingérer en temps réel** depuis Kafka (Structured Streaming)
- **Produire des KPIs métier** : chiffre d'affaires, segmentation RFM

---

## Architecture

```
┌─────────────┐     ┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│ PostgreSQL  │────▶│    BRONZE    │────▶│    SILVER    │────▶│     GOLD     │
│ (Northwind) │     │  (brut)      │     │  (nettoyé)   │     │  (KPIs)      │
└─────────────┘     └──────────────┘     └──────────────┘     └──────────────┘
                          ▲
┌─────────────┐           │
│   Kafka     │───────────┘
│ (streaming) │  Structured Streaming
└─────────────┘
```

| Couche     | Contenu                                                   | Stockage MinIO      |
|------------|-----------------------------------------------------------|---------------------|
| **Bronze** | Tables brutes + métadonnées techniques + commandes Kafka  | `s3a://bronze/`     |
| **Silver** | Dimensions nettoyées + table de faits (modèle en étoile)  | `s3a://silver/`     |
| **Gold**   | CA total, CA par pays, segmentation RFM                   | `s3a://gold/`       |

---

## Stack technique

| Service             | Image Docker                         | Port(s)       |
|---------------------|--------------------------------------|---------------|
| **PostgreSQL 16**   | `postgres:16-alpine`                 | `5432`        |
| **MinIO** (S3)      | `minio/minio:latest`                 | `9000` / `9001` |
| **Kafka** (KRaft)   | `confluentinc/cp-kafka:7.5.0`        | `9092`        |
| **Kafka UI**        | `provectuslabs/kafka-ui:latest`      | `8082`        |
| **JupyterLab + PySpark** | `jupyter/pyspark-notebook:latest` | `8888`    |

**Packages Spark chargés automatiquement :**
- `org.postgresql:postgresql:42.7.4` — driver JDBC
- `org.apache.hadoop:hadoop-aws:3.3.4` — connecteur S3A pour MinIO
- `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0` — connecteur Kafka

---

## Démarrage rapide

### Prérequis

- [Docker](https://docs.docker.com/get-docker/) et [Docker Compose](https://docs.docker.com/compose/) installés

### Lancement

```bash
# Cloner le projet et se placer dans le dossier
cd tp_final

# Démarrer toute la stack
docker compose up -d
```

L'initialisation automatique effectue :
1. Création de la base PostgreSQL avec le schéma **Northwind** (import automatique)
2. Création des buckets MinIO : `bronze`, `silver`, `gold`
3. Démarrage de Kafka en mode KRaft (sans Zookeeper)
4. Lancement de JupyterLab avec PySpark

### Exécution du pipeline

1. Ouvrir **JupyterLab** : [http://localhost:8888](http://localhost:8888) (pas de token requis)
2. Naviguer vers `work/TP_DataLake_Medallion.ipynb`
3. Exécuter les cellules séquentiellement (Shift+Enter)

### Arrêt

```bash
docker compose down
# Pour supprimer aussi les volumes (données) :
docker compose down -v
```

---

## Structure du projet

```
tp_final/
├── docker-compose.yml              # Orchestration de la stack complète
├── TP_DataLake_Medallion.ipynb      # Notebook principal (pipeline complet)
├── Projet final Data Lake.pdf       # Consigne du TP
├── README.md                        # Ce fichier
├── telemetry.png                    # Capture Kafka UI
├── bronze.png                       # Capture MinIO — bucket Bronze
├── silver.png                       # Capture MinIO — bucket Silver
└── gold.png                         # Capture MinIO — bucket Gold
```

---

## Pipeline — détail des phases

### Phase 1 — Ingestion Bronze

**Objectif** : copier les tables opérationnelles brutes dans `s3a://bronze/` sans transformation métier.

- **Fonction générique** `read_postgres_table()` → réutilisable pour n'importe quelle table
- **Métadonnées techniques** ajoutées systématiquement :
  - `_ingestion_timestamp` — horodatage UTC de l'ingestion
  - `_source_system` — valeur `"postgresql"`
  - `_table_name` — nom de la table source
- **Format** : Parquet (colonnaire, compressé, typé)
- **Partitionnement** : par `_ingestion_date` (`YYYY-MM-DD`)

**Tables ingérées :**

| Tables obligatoires | Tables bonus     |
|---------------------|------------------|
| `customers` (91)    | `employees` (9)  |
| `orders` (830)      | `suppliers` (29) |
| `order_details` (2155) | `categories` (8) |
| `products` (77)     |                  |

### Phase 2 — Raffinement Silver

**Objectif** : transformer les données brutes en tables exploitables (modèle en étoile). Chaque couche ne dépend que de la précédente (principe Medallion).

| Table Silver       | Transformations appliquées                                          |
|--------------------|---------------------------------------------------------------------|
| **Dim_Customers**  | `company_name` en InitCap, `country` en MAJUSCULES, dédoublonnage sur `customer_id` |
| **Dim_Products**   | Jointure produits ↔ catégories, `stock_status` = `CRITIQUE` si stock < 10, sinon `NORMAL` |
| **Fact_Orders**    | Jointure `orders` + `order_details`, calcul `montant_net = unit_price × quantity × (1 − discount)` |

**Qualité des données** : dédoublonnage sur clé métier + typage explicite (`cast`) de toutes les colonnes.

### Phase 3 — Streaming Kafka

**Objectif** : ingestion temps réel de nouvelles commandes simulées.

1. **Producer Python** (thread en arrière-plan) : génère 200 commandes JSON aléatoires sur le topic `telemetry_orders`
2. **Consumer Spark Structured Streaming** :
   - Lit les messages Kafka en temps réel
   - Parse le JSON avec un schéma explicite
   - Écrit en `s3a://bronze/kafka_orders/` (format Parquet, mode `append`)
   - Checkpoint dans `s3a://bronze/_checkpoints/kafka_orders/` (tolérance aux pannes)

### Phase 4 — Intégration Batch / Streaming

**Choix retenu** : les deux options sont implémentées.

- **Option A** (séparé) : `Fact_Orders` (batch) et `kafka_orders` (streaming) restent distincts
- **Option B** (bonus — union) : `unionByName` des deux sources après recalcul d'un `montant_net` uniforme → **2 355 lignes** (2 155 batch + 200 streaming)

### Phase 5 — Analyse Gold

Indicateurs métier écrits dans `s3a://gold/` :

| KPI                          | Résultat                     |
|------------------------------|------------------------------|
| **CA total**                 | **1 265 793,04**             |
| **Top 3 pays**               | USA, Germany, Austria        |
| **Clients Champions (RFM)**  | **25** clients               |

**Segmentation RFM complète** (Récence, Fréquence, Montant) :
- Score par quartile (`ntile(4)`) pour chaque dimension
- `rfm_score` = R + F + M (de 3 à 12)
- 4 segments : Champions (≥10), Fidèles (≥7), À risque (≥4), Perdus (<4)

### Dashboard

Cellule de synthèse affichant :
- CA total formaté
- Top 3 pays par CA
- Nombre de clients Champions

---

## Interfaces Web

| Interface         | URL                                          | Identifiants              |
|-------------------|----------------------------------------------|---------------------------|
| **JupyterLab**    | [http://localhost:8888](http://localhost:8888) | *(pas de token)*          |
| **MinIO Console** | [http://localhost:9001](http://localhost:9001) | `minioadmin` / `minioadmin` |
| **Kafka UI**      | [http://localhost:8082](http://localhost:8082) | *(pas d'auth)*            |

---

## Résultats obtenus

### Couverture des livrables

| Livrable attendu                        | Statut |
|-----------------------------------------|--------|
| Pipeline fonctionnel de bout en bout    | ✅      |
| Ingestion Bronze (4 tables obligatoires)| ✅      |
| Tables bonus (employees, suppliers, categories) | ✅ |
| Métadonnées techniques (_ingestion_timestamp, etc.) | ✅ |
| Partitionnement Parquet par date        | ✅      |
| Silver : Dim_Customers, Dim_Products, Fact_Orders | ✅ |
| Qualité des données (dédoublonnage, typage) | ✅  |
| Streaming Kafka (producer + consumer)   | ✅      |
| checkpointLocation + outputMode("append") | ✅    |
| Intégration batch/streaming (Option A + B) | ✅    |
| KPI : CA total + CA par pays            | ✅      |
| Analyse RFM complète (bonus)            | ✅      |
| Cellule Dashboard                       | ✅      |
| Captures Kafka UI + MinIO               | ✅      |
| Code commenté, phases identifiées       | ✅      |

---

## Captures d'écran

### Kafka UI — Topic `telemetry_orders`
![Kafka UI](./telemetry.png)

### MinIO — Bucket Bronze
![MinIO Bronze](./bronze.png)

### MinIO — Bucket Silver
![MinIO Silver](./silver.png)

### MinIO — Bucket Gold
![MinIO Gold](./gold.png)
