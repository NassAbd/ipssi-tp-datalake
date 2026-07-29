# 🪣 MinIO — Le stockage objet S3-compatible qui révolutionne les Data Lakes

> **Présentation Meetup Big Data**  
> *MinIO : l'alternative open source à AWS S3 pour vos datalakes on-premise et hybrides*

---

## Table des matières

1. [Introduction](#1-introduction)
2. [Cas d'usage : quand MinIO est indispensable](#2-cas-dusage--quand-minio-est-indispensable)
3. [Prise en main](#3-prise-en-main)
4. [Forces et faiblesses](#4-forces-et-faiblesses)
5. [Comparaison avec les concurrents](#5-comparaison-avec-les-concurrents)
6. [Architecture et fonctionnement](#6-architecture-et-fonctionnement)
7. [Déploiement Docker & Kubernetes](#7-déploiement-docker--kubernetes)
8. [Démo : Data Lake Medallion avec MinIO](#8-démo--data-lake-medallion-avec-minio)
9. [Conclusion](#9-conclusion)
10. [Sources et Références](#10-sources-et-références)

---

## 1. Introduction

### Qu'est-ce que MinIO ?

MinIO est un système de **stockage objet open source** (licence AGPLv3), haute performance, **100% compatible avec l'API Amazon S3**. Écrit en **Go**, il se déploie comme un unique binaire — pas de dépendances complexes, pas de base de données interne.

- 📅 **Créé en 2014** par Anand Babu Periasamy, Garima Kapoor et Harshavardhana
- 🏢 **MinIO Inc.** (entreprise derrière le projet)
- ⭐ **89 000+ stars GitHub**
- 🐳 **1 milliard+ de pulls Docker**

### ⏳ Pourquoi MinIO en 2026 ?

> *"Oui, MinIO a 12 ans. Mais comme Linux dans les années 2000 — ce n'est pas le plus jeune, c'est le plus pertinent **aujourd'hui**."*

**On ne va pas se mentir :** créé en 2014, MinIO n'est pas un nouveau-né. Dans un écosystème où les outils apparaissent (et disparaissent) en quelques mois, 12 ans, ça peut faire tiquer. Mais c'est précisément ce qui rend MinIO pertinent **maintenant** :

| Ce qui a changé depuis 2020 | Pourquoi MinIO est LA bonne réponse |
|---|---|
| **Le Data Lakehouse explose** — le stockage objet devient le socle des architectures modernes, remplaçant HDFS | MinIO est le stockage objet S3-compatible le plus performant et le plus déployé en auto-hébergé |
| **41% des entreprises prévoient le stockage objet pour l'IA** (2024) — les workloads GPU ont besoin de débit, pas de complexité | MinIO AIStor (2025) est la première plateforme à supporter l'API S3 Express One Zone d'Amazon — latence < 1ms |
| **Le vendor lock-in fait peur** — personne ne veut être prisonnier d'AWS | Même API que S3, mais vos données sont chez vous. Zéro frais d'egress. |
| **Les LLMs et le MLOps exigent des datasets massifs** stockés efficacement | Architecture shared-nothing, 1,2 Go/s en lecture — les GPU n'attendent pas |

**Pourquoi 2014 n'est pas un problème :**

1. 🏗️ **L'adoption massive est récente (2020+)** — WeChat, Walmart, Robinhood, LinkedIn ne l'ont pas adopté en 2014. Ils l'ont adopté quand le besoin de stockage objet auto-hébergé est devenu critique, c'est-à-dire maintenant.
2. 🚀 **MinIO AIStor (2025)** prouve que le projet innove activement — support de S3 Express API, optimisation GPU Direct, chiffrement hardware. Pas un projet en maintenance, un projet en conquête.
3. 🛡️ **La maturité est un atout** — 89 000+ stars, 1 milliard+ de pulls Docker, des centaines de contributeurs. L'outil est stable, éprouvé en production à l'échelle du milliard d'objets.
4. ⏰ **Le timing est parfait** — le monde data de 2016 n'avait pas besoin de MinIO comme celui de 2026 en a besoin. MinIO n'est pas en retard, il est arrivé au bon moment et a eu le temps de mûrir pour le moment où le besoin exploserait.

> **TL;DR :** MinIO a l'âge de Kubernetes (2014 aussi). Personne ne dirait que Kubernetes est « trop vieux ». La question n'est pas la date de naissance, c'est la pertinence pour les problèmes **d'aujourd'hui**. Et sur ce terrain, MinIO est probablement l'outil le mieux positionné de tout ce meetup.

### Positionnement

```
┌─────────────────────────────────────────────────┐
│                 ÉCOSYSTÈME DATA                  │
│                                                 │
│  Compute ──── Spark, Trino, Presto, Dask        │
│  Streaming ── Kafka, Pulsar                     │
│  Storage ───► MinIO ◄── stockage objet S3       │
│  Catalog ──── Hive Metastore, Unity Catalog     │
│  Format ──── Parquet, Iceberg, Delta Lake       │
│                                                 │
└─────────────────────────────────────────────────┘
```

MinIO joue le rôle de **couche de stockage** au cœur des architectures data modernes. Il remplace HDFS dans les nouveaux designs et offre une alternative auto-hébergée à S3.

### Pourquoi c'est intéressant aujourd'hui ?

- **41% des entreprises utilisent ou prévoient d'utiliser le stockage objet pour leurs workloads IA** (source : enquête MinIO 2024)
- **Le Data Lakehouse sur stockage objet devient le standard** : WeChat, Walmart, Robinhood l'ont adopté
- **MinIO AIStor** (2025) : première plateforme de stockage à supporter l'API S3 Express d'Amazon pour les workloads IA

### 💭 Pourquoi ce sujet a été choisi

Lors de la sélection d'une technologie pour le meetup, l'hésitation portait sur plusieurs options. Kafka et Spark étaient très attractifs, mais risquaient d'être surreprésentés. En travaillant sur les TPs précédents, un constat s'est imposé : à chaque fois que Spark ou dbt étaient utilisés, l'écriture se faisait dans des fichiers Parquet en local. C'était pratique pour les exercices, mais en conditions réelles, ces fichiers doivent être stockés quelque part — et ce quelque part est presque toujours du stockage objet S3-compatible.

L'existence de MinIO était connue, mais sans approfondissement particulier sur ses capacités réelles. En creusant, on s'aperçoit que c'est *le* standard open source pour remplacer S3 en auto-hébergé, que des entreprises comme WeChat et Walmart l'utilisent en production, et qu'il s'intègre naturellement avec tout l'écosystème étudié (Spark, Kafka, Trino…). C'est devenu une évidence : présenter MinIO permet de présenter la pièce manquante de toutes les architectures de TP.

---

## 2. Cas d'usage : quand MinIO est indispensable

### 🎯 Use Case #1 : Data Lake / Lakehouse

**Le cas d'usage phare.** MinIO sert de fondation pour un Data Lake en architecture Medallion (Bronze → Silver → Gold).

```
Sources           Data Lake (MinIO)              Consommation
─────────         ─────────────────              ────────────
PostgreSQL ──┐    ┌─────────────────┐           Spark
Kafka ───────┼───►│ bronze/ (brut)  │──┐        Trino
APIs ────────┘    │ silver/ (clean) │──┼───────► dbt
                  │ gold/   (KPIs)  │──┘        Tableau
                  └─────────────────┘           Jupyter
```

**Pourquoi MinIO plutôt que HDFS ?**
- API S3 standard → compatibilité avec tous les outils modernes
- Pas de NameNode → pas de single point of failure
- Déploiement plus simple qu'un cluster Hadoop

### 🎯 Use Case #2 : Workloads IA / Machine Learning

- **Stockage des datasets d'entraînement** (images, textes, vidéos)
- **Checkpoints de modèles** → versioning natif
- **Feature Store** pour le ML serving
- **MinIO AIStor** supporte l'API S3 Express One Zone → latence < 1ms pour les petits objets

### 🎯 Use Case #3 : Backup et Disaster Recovery

- Réplication multi-site avec **MinIO Mirroring**
- **Versioning** natif → rollback instantané
- **Object Lock** (WORM) → protection contre les ransomwares
- Compatible avec les outils de backup : Veeam, Commvault, Restic

### 🎯 Use Case #4 : Cloud Hybride & Multi-Cloud

- Même API partout (on-prem, AWS, GCP, Azure)
- Évite le **vendor lock-in** : vos données ne sont pas prisonnières d'un cloud
- **Federation** : un namespace unifié sur plusieurs clusters

### 🎯 Use Case #5 : Edge / IoT

- Binaire léger (~100 Mo), démarre en secondes
- Parfait pour les déploiements edge (usines, véhicules, magasins)
- Données IoT → MinIO edge → réplication vers le cloud central

---

## 3. Prise en main

### 3.1 Installation

#### Docker (recommandé pour le dev)

```bash
# Démarrage simple
docker run -d \
  --name minio \
  -p 9000:9000 \
  -p 9001:9001 \
  -e MINIO_ROOT_USER=admin \
  -e MINIO_ROOT_PASSWORD=admin123 \
  -v ~/minio-data:/data \
  minio/minio server /data --console-address ":9001"
```

#### Bare metal (Linux)

```bash
wget https://dl.min.io/server/minio/release/linux-amd64/minio
chmod +x minio
MINIO_ROOT_USER=admin MINIO_ROOT_PASSWORD=admin123 ./minio server /data
```

#### Docker Compose (multi-services)

```yaml
services:
  minio:
    image: minio/minio:latest
    ports:
      - "9000:9000"   # API S3
      - "9001:9001"   # Console Web
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadmin
    volumes:
      - minio_data:/data
    command: server /data --console-address ":9001"

  minio-init:
    image: minio/mc
    depends_on:
      - minio
    entrypoint: >
      /bin/sh -c "
      mc alias set myminio http://minio:9000 minioadmin minioadmin;
      mc mb myminio/bronze;
      mc mb myminio/silver;
      mc mb myminio/gold;
      "
```

### 3.2 CLI : `mc` (MinIO Client)

Le couteau suisse pour interagir avec MinIO :

```bash
# Installer mc
wget https://dl.min.io/client/mc/release/linux-amd64/mc
chmod +x mc

# Configurer un alias
mc alias set myminio http://localhost:9000 minioadmin minioadmin

# Opérations de base
mc mb myminio/mon-bucket              # Créer un bucket
mc ls myminio                         # Lister les buckets
mc cp fichier.parquet myminio/bronze/ # Uploader un fichier
mc cat myminio/bronze/fichier.parquet # Lire un fichier
mc rm myminio/bronze/fichier.parquet  # Supprimer
mc mirror ./local/ myminio/bronze/    # Synchroniser un dossier

# Administration
mc admin info myminio                 # Infos cluster
mc admin policy list myminio          # Lister les policies
mc admin user add myminio nouveluser  # Créer un utilisateur
```

### 3.3 Console Web (UI)

Accessible sur le port **9001** :

- **Dashboard** : état du cluster, utilisation disque, nombre d'objets
- **Object Browser** : explorer/naviguer dans les buckets
- **Gestion des utilisateurs et policies** IAM-compatible
- **Monitoring** : métriques, logs, alertes
- **Tiering & Lifecycle** : règles de rétention et migration entre tiers

### 3.4 SDKs — Acquisition et traitement des données

MinIO est compatible avec **tous les SDKs AWS S3** :

#### Python (boto3)

```python
import boto3
from botocore.client import Config

s3 = boto3.client(
    's3',
    endpoint_url='http://localhost:9000',
    aws_access_key_id='minioadmin',
    aws_secret_access_key='minioadmin',
    config=Config(signature_version='s3v4'),
    region_name='us-east-1'
)

# Créer un bucket
s3.create_bucket(Bucket='mon-bucket')

# Upload
s3.upload_file('data.csv', 'mon-bucket', 'raw/data.csv')

# Download
s3.download_file('mon-bucket', 'raw/data.csv', 'local_copy.csv')

# Lister
for obj in s3.list_objects_v2(Bucket='mon-bucket')['Contents']:
    print(obj['Key'])
```

#### PySpark (via S3A connector)

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("MinIO Data Lake") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

# Lire un fichier Parquet depuis MinIO
df = spark.read.parquet("s3a://bronze/orders/")
df.show()

# Écrire le résultat des transformations
df_transformed.write.mode("overwrite").parquet("s3a://silver/dim_customers/")
```

#### Java, Go, JavaScript, .NET...

Tous les SDKs qui fonctionnent avec S3 fonctionnent avec MinIO. Il suffit de changer l'`endpoint_url`.

---

## 4. Forces et faiblesses

### ✅ Forces

| Force | Description |
|---|---|
| **🚀 Performance** | Débit mesuré lors des tests : **~110 Mo/s** en upload/download sur Docker/VPS OVH (SSD virtualisé). La doc annonce jusqu'à 1,2 Go/s sur NVMe bare metal distribué. Écrit en Go, compilé en code natif, opérations I/O minimales |
| **🔄 Compatibilité S3** | L'API S3 la plus complète du marché open source. Tout outil compatible S3 fonctionne |
| **📦 Simplicité** | Un seul binaire. Pas de dépendances. Démarrage en quelques secondes |
| **🛡️ Erasure Coding** | Tolérance de panne disque sans réplication complète (EC:8 → 8 data + 8 parity, survit à 8 pannes) |
| **📈 Scalabilité horizontale** | Architecture shared-nothing. Ajout de nœuds sans downtime |
| **🔐 Sécurité** | Chiffrement SSE (AES-256-GCM), IAM policies, Object Lock, versioning |
| **🐳 Cloud-native** | Excellente intégration Kubernetes (Operator, Helm, StatefulSets) |
| **💸 Coût** | Gratuit (AGPLv3). Pas de frais d'egress, pas de coût par requête |
| **🤖 IA-ready** | AIStor avec S3 Express API pour les workloads GPU-bound |

**📊 Benchmark de performance :** Sur le VPS OVH avec MinIO dans Docker, un débit réel de **104 Mo/s en upload** et **117 Mo/s en download** a été mesuré (fichier de 500 Mo, moyenne sur 3 runs). L'overhead S3 représente environ 30% par rapport à un `cp` local. Voir le [script de benchmark complet](./benchmark_minio.sh) pour reproduire la mesure. Ces chiffres, bien que loin du 1,2 Go/s théorique sur NVMe bare metal, restent très confortables pour un projet data de taille moyenne.

### ❌ Faiblesses

| Faiblesse | Description |
|---|---|
| **📌 Stockage objet uniquement** | Pas de stockage bloc (comme Ceph RBD) ni fichier POSIX (comme NFS/CephFS) |
| **⚖️ Licence AGPLv3** | Oblige à publier les modifications si vous modifiez MinIO et l'exposez en SaaS. Utilisation « as-is » parfaitement légale (voir détail ci-dessous) |
| **👥 Petite équipe** | Communauté plus petite que Ceph. Documentation parfois en retard |
| **💾 Pas de réelle compression/déduplication** | Stocke les objets "tels quels", repose sur les formats (Parquet, ZSTD) pour la compression |
| **🌐 Pas de multi-datacenter natif** | La réplication multi-site nécessite `mc mirror` ou des outils externes (pas de réplication active-active native) |
| **📊 Pas de catalogue de métadonnées** | Pas de Hive Metastore intégré. À coupler avec un catalogue externe |

---

### 🔍 Zoom sur la licence AGPLv3 — Faut-il vraiment s'inquiéter ?

Beaucoup de monde panique en voyant « AGPLv3 », mais en réalité, 99% des usages de MinIO ne sont pas concernés par ses contraintes. Voici ce qu'il faut comprendre concrètement.

#### Ce que l'AGPLv3 implique vraiment

L'AGPLv3 est une variante de la GPLv3 créée pour colmater la **« faille SaaS »** (ASP loophole). La GPL classique oblige à publier les sources seulement quand on *distribue* le logiciel modifié. L'AGPL va plus loin : **si vous modifiez MinIO et que vous l'exposez via un réseau** (SaaS, API, service web), vous devez fournir le code source de vos modifications aux utilisateurs.

Mais voici le point crucial : **utiliser MinIO sans modifier son code source ne déclenche AUCUNE obligation.** Vous pouvez parfaitement :

| Situation | Obligation AGPLv3 ? |
|---|---|
| Utiliser MinIO comme stockage objet (sans modifier le code) | ❌ Aucune obligation |
| Déployer MinIO en production en entreprise | ❌ Aucune obligation |
| Faire des appels API S3 depuis votre application | ❌ Aucune obligation |
| Packager MinIO dans une image Docker non modifiée | ❌ Aucune obligation |
| Modifier le code source de MinIO **et le garder en interne** seulement | ❌ Pas d'obligation non plus (pas d'exposition réseau publique) |
| Modifier le code source de MinIO **et l'exposer comme SaaS** | ✅ Obligation de publier les modifications |
| Distribuer une version modifiée de MinIO à des clients | ✅ Obligation de publier les sources modifiées |

#### Quand c'est bloquant (rare en pratique)

Le seul cas problématique : vous construisez un **produit SaaS propriétaire** qui repose sur une version *modifiée* du cœur de MinIO, et vous exposez ce service modifié à des utilisateurs via le réseau. Dans ce scénario, vous devez ouvrir vos modifications.

**Combien d'entreprises sont dans ce cas ?** Très peu. La quasi-totalité des déploiements utilisent MinIO comme une brique de stockage, sans jamais toucher au code source du serveur.

#### Quand c'est totalement OK (99% des usages)

- ✅ **Data Lake d'entreprise** : tu déploies MinIO en interne, tes data engineers lisent/écrivent via l'API S3 → **aucun problème**
- ✅ **Stockage pour application SaaS** : ton app utilise MinIO pour stocker des fichiers, mais MinIO est un service tiers non modifié → **aucun problème** (comme utiliser PostgreSQL ou Redis)
- ✅ **Cloud hybride** : tu fais du mirroring entre on-prem et cloud → **parfaitement légal**
- ✅ **IA / ML** : tu stockes des datasets et checkpoints → **zéro contrainte**
- ✅ **Startup qui vend un produit** : tant que tu ne modifies pas le binaire MinIO et que tu ne le redistribues pas modifié, tu es tranquille

#### Comparaison rapide : MinIO (AGPLv3) vs Ceph (LGPL)

| | MinIO | Ceph |
|---|---|---|
| **Licence** | AGPLv3 | LGPLv2.1 |
| **Ce qu'elle couvre** | Le serveur MinIO lui-même | La bibliothèque librados et les composants Ceph |
| **Contrainte SaaS** | Oblige à publier les modifs si exposées en réseau | Pas de contrainte réseau (LGPL = linkage uniquement) |
| **Pourquoi certains préfèrent Ceph** | Pour intégrer du stockage modifié dans un produit propriétaire sans risque juridique | LGPL plus permissive pour l'intégration dans des produits closed-source |
| **Pourquoi d'autres choisissent MinIO quand même** | L'écrasante majorité des utilisateurs ne modifient pas le code source → la licence n'est pas un problème | La complexité opérationnelle de Ceph est un coût bien plus réel que le risque AGPL |

**En résumé :** la différence de licence entre MinIO et Ceph est un vrai critère si vous construisez un produit qui modifie le moteur de stockage lui-même. Pour tous les autres, c'est un faux problème — la simplicité et les performances de MinIO pèsent bien plus lourd dans la balance.

---

## 5. Comparaison avec les concurrents

### MinIO vs AWS S3 vs Ceph vs HDFS

| Critère | **MinIO** | **AWS S3** | **Ceph (RADOS)** | **HDFS** |
|---|---|---|---|---|
| **Type** | Stockage objet | Stockage objet managé | Stockage unifié (objet/bloc/fichier) | Système de fichiers distribué |
| **API** | S3 native | S3 native | S3 (via RGW) + Swift | API Hadoop, pas S3 |
| **Déploiement** | Simple (1 binaire) | Zéro (managé) | Complexe | Complexe (NameNode + DataNodes) |
| **Performance** | Excellente (~1 Go/s) | Variable (selon tier) | Bonne | Bonne (mais limité par NameNode) |
| **Scalabilité** | Horizontale, sans SPOF | Illimitée (AWS) | Horizontale, sans SPOF | Limitée par le NameNode |
| **Licence** | AGPLv3 | Propriétaire | LGPL | Apache 2.0 |
| **Coût** | Gratuit (hors infra) | Pay-per-use + egress | Gratuit (hors infra) | Gratuit (hors infra) |
| **Opérations** | Faible à modéré | Très faible | Élevé | Élevé |
| **K8s natif** | ✅ Excellent | ❌ (service AWS) | ⚠️ Via Rook | ❌ Pas natif |
| **Cas idéal** | Data Lake, AI/ML, cloud hybride | Apps SaaS, stockage cloud-first | Cloud privé, virtualisation | Legacy Hadoop |

### MinIO vs ses concurrents directs (stockage objet open source S3-compatible)

Au-delà de S3, Ceph et HDFS — qui ne sont pas des concurrents directs dans la catégorie « stockage objet S3-compatible open source » — il existe plusieurs alternatives qui visent exactement le même créneau que MinIO. Voici comment elles se comparent :

| Outil | Langage | Création | Licence | Particularité |
|---|---|---|---|---|
| **MinIO** | Go | 2014 | AGPLv3 | Le plus connu, perf extrême, écosystème riche |
| **Garage** | Rust | 2022 | AGPLv3 | Ultra-léger, multi-datacenter natif, auto-healing |
| **SeaweedFS** | Go | 2014 | Apache 2.0 | Stockage objet + fichier, multi-tier (HDD/SSD/NVMe) |
| **OpenStack Swift** | Python | 2010 | Apache 2.0 | Mature, cloud privé, intégré à l'écosystème OpenStack |
| **Ceph RADOS Gateway** | C++ | 2012 | LGPL | Stockage unifié objet/bloc/fichier, déploiement lourd |

#### 🚗 Garage — Le challenger Rust ultra-léger

Développé par Deuxfleurs (hébergeur associatif français), Garage est pensé pour les **petits et moyens déploiements** (3 à 10 nœuds). Chaque nœud pèse quelques Mo, tourne sur un Raspberry Pi, et gère la **réplication multi-datacenter de façon native** (sans outil externe comme `mc mirror`). L'auto-healing est automatique et le rebalancing se fait en douceur.

**Quand le choisir plutôt que MinIO ?** Si vous avez besoin de déployer du stockage objet sur du **matériel très modeste** (ARM, faible RAM) ou si le **multi-datacenter actif-actif** est un besoin critique et que vous ne voulez pas gérer la réplication vous-même.

#### 🌿 SeaweedFS — Le couteau suisse multi-protocole

SeaweedFS est le seul de la liste à proposer du **stockage objet S3 + stockage fichier (POSIX FUSE)** + du stockage blob, le tout avec un système de **tiering automatique** entre disques chauds (NVMe), tièdes (SSD) et froids (HDD). Idéal pour les architectures qui mélangent batch lourd et petits fichiers.

**Quand le choisir plutôt que MinIO ?** Si votre projet mélange **stockage objet et accès fichiers classiques** (montage FUSE, NFS), ou si vous voulez faire du **tiering automatisé multi-supports** sans couche externe.

#### ☁️ OpenStack Swift — L'ancêtre du cloud privé

Swift est le composant stockage objet d'OpenStack, déployé à grande échelle depuis 2010 (CERN, Rackspace). Très mature, il est le choix naturel si votre infra est **déjà sous OpenStack**. En revanche, il est plus lourd à opérer et moins performant que MinIO sur du matériel récent.

**Quand le choisir plutôt que MinIO ?** Si vous êtes déjà dans un **écosystème OpenStack** (Nova, Keystone, Neutron) et que l'intégration native avec ces services est prioritaire sur la performance brute.

#### 🐙 Ceph RADOS Gateway — L'usine à gaz unifiée

Le RGW (RADOS Gateway) est la façade S3/Swift de Ceph. Il transforme un cluster Ceph en stockage objet compatible S3 tout en gardant l'accès bloc (RBD) et fichier (CephFS). La contrepartie : un déploiement et une maintenance bien plus complexes que MinIO.

**Quand le choisir plutôt que MinIO ?** Si vous avez besoin de **stockage unifié** (objet, bloc ET fichier) sur le même cluster, et que vous avez une équipe ops capable de gérer Ceph.

### Pourquoi le choix s'est porté sur MinIO plutôt que ces alternatives

Dans le cadre de la découverte de l'écosystème Big Data, le choix s'est porté sur MinIO pour trois raisons simples. D'abord, c'est le plus **documenté et le plus utilisé** : 89k+ stars GitHub, des milliers de tutoriels, une communauté active — ce qui facilite grandement l'apprentissage. Ensuite, le déploiement est **immédiat** : un seul binaire ou `docker run`, pas besoin d'un cluster de 10 machines pour tester. Enfin, la **compatibilité S3 est irréprochable** : tout l'apprentissage sur MinIO est transposable à AWS S3, ce qui constitue un vrai plus pour la formation. Garage et SeaweedFS sont techniquement excellents mais moins répandus en entreprise ; Ceph et Swift sont trop lourds pour un projet d'étude. MinIO coche toutes les cases pour apprendre le stockage objet dans un contexte Data Lake sans se perdre dans la complexité opérationnelle.

### Quand choisir MinIO ?

```
Vous avez besoin de stockage objet dans VOTRE infra ?
         │
    ┌────┴────┐
    OUI      NON → AWS S3
    │
    ├─ Juste de l'objet ? → MinIO ✅
    │
    └─ Objet + bloc + fichier ? → Ceph
```

### Comparaison avec les autres outils du cours

| Technologie | Rôle | Comment MinIO s'intègre |
|---|---|---|
| **PostgreSQL** | Base relationnelle (source) | MinIO stocke les données ingérées en Parquet |
| **Kafka** | Streaming temps réel | Kafka produit → Spark consomme → MinIO stocke |
| **Spark** | Moteur de calcul | Lit/écrit directement dans MinIO via S3A |
| **Elasticsearch** | Moteur de recherche | MinIO peut servir de snapshot repository |
| **dbt** | Transformations SQL | dbt + Trino lisent les données depuis MinIO |

---

## 6. Architecture et fonctionnement

### 6.1 Vue d'ensemble

```
┌────────────────────────────────────────────────────────┐
│                     CLIENT LAYER                        │
│  SDK (boto3, mc, aws-cli)    │    API REST S3 (HTTP)   │
└────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────┐
│                   MINIO SERVER                          │
│                                                        │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │  IAM     │  │  Policy  │  │  Notification  │        │
│  │  (Auth)  │  │  Engine  │  │  (Webhook,     │        │
│  │          │  │          │  │   Kafka, MQTT)  │        │
│  └──────────┘  └──────────┘  └──────────┘             │
│                                                        │
│  ┌──────────────────────────────────────┐              │
│  │         STORAGE ENGINE               │              │
│  │  ┌────────────┐  ┌───────────────┐   │              │
│  │  │ Erasure    │  │ Consistent    │   │              │
│  │  │ Coding     │  │ Hashing       │   │              │
│  │  └────────────┘  └───────────────┘   │              │
│  │  ┌────────────┐  ┌───────────────┐   │              │
│  │  │ Bit Rot    │  │ Object        │   │              │
│  │  │ Protection  │  │ Healing       │   │              │
│  │  └────────────┘  └───────────────┘   │              │
│  └──────────────────────────────────────┘              │
└────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────┐
│                  STORAGE (disks)                        │
│  /data1    /data2    /data3    ...    /dataN            │
└────────────────────────────────────────────────────────┘
```

### 6.2 Erasure Coding — Le cœur de MinIO

**Principe :** Au lieu de répliquer les données (3x comme HDFS), MinIO découpe chaque objet en **data shards** + **parity shards**.

```
Objet original (8 Mo)
        │
        ▼
┌───┬───┬───┬───┬───┬───┬───┬───┐  ◄── 8 data shards (1 Mo chacun)
│ D1│ D2│ D3│ D4│ D5│ D6│ D7│ D8│
├───┼───┼───┼───┼───┼───┼───┼───┤
│ P1│ P2│ P3│ P4│ P5│ P6│ P7│ P8│  ◄── 8 parity shards
└───┴───┴───┴───┴───┴───┴───┴───┘
        │
        ▼  Distribués sur 16 drives
┌──┐ ┌──┐ ┌──┐ ┌──┐     ┌──┐ ┌──┐
│D1│ │D2│ │D3│ │D4│ ... │P7│ │P8│
└──┘ └──┘ └──┘ └──┘     └──┘ └──┘
💾1  💾2  💾3  💾4       💾15 💾16
```

**Avantages clés :**
- ✅ **Survit à la perte de 8 drives** sur 16 (EC:8)
- ✅ **50% d'overhead** de stockage (vs 200% pour la réplication 3x)
- ✅ **Reconstruction parallèle** : quand un disque meurt, tous les autres participent à la reconstruction
- ✅ **Pas de hot spare** nécessaire

| Configuration | Data | Parity | Drives min | Tolérance pannes | Overhead |
|---|---|---|---|---|---|
| EC:2 | 2 | 2 | 4 | 2 | 50% |
| EC:4 | 4 | 4 | 8 | 4 | 50% |
| EC:6 | 6 | 6 | 12 | 6 | 50% |
| EC:8 | 8 | 8 | 16 | 8 | 50% |

### 💭 Ce qui s'avère impressionnant

L'Erasure Coding est sans doute l'aspect le plus marquant lors de l'étude de MinIO. Le principe classique de la réplication (HDFS fait 3 copies et consomme 300% d'espace) est connu, mais le fait de pouvoir survivre à la perte de *la moitié* des disques avec seulement 50% d'overhead est particulièrement remarquable.

En analysant le fonctionnement, on constate l'utilisation de Reed-Solomon — le même algorithme que pour les QR codes et les CD/DVD. Le principe est élégant : un fichier est découpé en N morceaux de données, M morceaux de parité sont calculés, et le tout est éparpillé sur des disques différents. Si un disque tombe en panne, la reconstruction s'effectue à partir de n'importe quel sous-ensemble de N morceaux parmi les N+M.

De plus, la reconstruction est **parallélisée** : tous les disques survivants travaillent simultanément pour régénérer les données manquantes, contrairement au rebuild d'un RAID classique où un seul disque de rechange supporte tout le trafic. Ainsi, un rebuild qui prendrait des heures en RAID se fait en quelques minutes avec MinIO.

C'est typiquement le genre de détail d'ingénierie qui fait la différence entre un outil de démonstration et un logiciel de stockage industriel éprouvé chez Walmart.

### 6.3 Stockage sur disque

MinIO stocke les objets **directement sur le filesystem**, sans base de données :

```
/data/bronze/
├── orders/
│   ├── _ingestion_date=2026-07-29/
│   │   ├── part-00000.parquet
│   │   └── part-00001.parquet
│   └── _ingestion_date=2026-07-28/
│       └── part-00000.parquet
└── customers/
    └── _ingestion_date=2026-07-29/
        └── part-00000.parquet
```

- **XL.Meta** : chaque objet a un fichier `xl.meta` contenant les métadonnées (version ID, checksum, timestamps)
- **Pas de base de données** : tout passe par le filesystem → simplicité maximale
- **Bit Rot Protection** : checksums SHA-256 vérifiés à chaque lecture

### 6.4 Distributed Mode — Scalabilité

En mode distribué, MinIO utilise un **consistent hashing** pour répartir les objets :

```
┌──────────────────────────────────────────────────┐
│                  MinIO Cluster                    │
│                                                  │
│  Node 1          Node 2          Node 3          │
│  ┌────────┐      ┌────────┐      ┌────────┐     │
│  │ 💾 💾 │      │ 💾 💾 │      │ 💾 💾 │     │
│  │ 💾 💾 │      │ 💾 💾 │      │ 💾 💾 │     │
│  └────────┘      └────────┘      └────────┘     │
│                                                  │
│  ┌──────────────────────────────────────────┐    │
│  │        Erasure Set (16 drives)            │    │
│  │  Un objet → 16 shards → 16 drives         │    │
│  └──────────────────────────────────────────┘    │
└──────────────────────────────────────────────────┘
```

- **Chaque nœud est indépendant** (shared-nothing)
- **Pas de maître/esclave** — tous les nœuds sont égaux
- **Ajout de nœud** : `minio server http://node{1...N}/data` → rebalancing automatique

---

## 7. Déploiement Docker & Kubernetes

### 7.1 Docker Compose — Stack Data Lake complète

Le projet de démonstration utilise le `docker-compose.yml` suivant :

```yaml
services:
  postgres:
    image: postgres:16-alpine
    ports: ["5432:5432"]
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: app

  minio:
    image: minio/minio:latest
    ports:
      - "9000:9000"   # API S3
      - "9001:9001"   # Console web
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadmin
    volumes:
      - minio_data:/data
    command: server /data --console-address ":9001"

  minio-init:
    image: minio/mc
    depends_on:
      minio:
        condition: service_healthy
    entrypoint: >
      /bin/sh -c "
      mc alias set myminio http://minio:9000 minioadmin minioadmin;
      mc mb myminio/bronze;
      mc mb myminio/silver;
      mc mb myminio/gold;
      "

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    ports: ["9092:9092"]
    # Configuration KRaft (sans Zookeeper)

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    ports: ["8082:8080"]

  jupyter:
    image: jupyter/pyspark-notebook:latest
    ports: ["8888:8888"]
    volumes:
      - .:/home/jovyan/work
    environment:
      - JUPYTER_ENABLE_LAB=yes

volumes:
  postgres_data:
  minio_data:
  kafka_data:
```

**Points clés de cette stack :**
- **MinIO-init** : conteneur éphémère qui crée les buckets automatiquement au démarrage
- **Healthcheck** : assure que MinIO est prêt avant que les autres services ne démarrent
- **Path-style access** obligatoire pour MinIO (pas de DNS virtuel comme AWS)

### 7.2 Kubernetes — via Helm

```bash
# Installation via Helm
helm repo add minio https://charts.min.io/
helm install my-minio minio/minio \
  --set rootUser=admin \
  --set rootPassword=admin123 \
  --set mode=distributed \
  --set replicas=4 \
  --set drivesPerNode=4 \
  --set resources.requests.memory=2Gi

# Vérifier
kubectl get pods -l app=minio
kubectl get svc my-minio
```

### 7.3 MinIO Operator (K8s natif)

Pour les déploiements production sur Kubernetes :

```bash
# Installer l'operator
kubectl apply -k github.com/minio/operator

# Créer un tenant (cluster MinIO managé)
kubectl apply -f - <<EOF
apiVersion: minio.min.io/v2
kind: Tenant
metadata:
  name: minio-tenant
  namespace: minio
spec:
  pools:
    - servers: 4
      volumesPerServer: 4
      volumeClaimTemplate:
        spec:
          accessModes: ["ReadWriteOnce"]
          resources:
            requests:
              storage: 1Ti
EOF
```

**L'Operator gère automatiquement :**
- Le provisioning des volumes
- Les mises à jour sans interruption
- Le scaling horizontal
- La rotation des certificats TLS

---

## 8. Démo : Data Lake Medallion avec MinIO

### 🎬 Contexte de la démo

On construit un **Data Lake complet** avec l'architecture Medallion :

```
PostgreSQL         MinIO (S3)              Analyses
(Northwind)        Data Lake               (Gold)
──────────         ─────────               ────────
                   ┌──────────┐
orders ──────────► │ BRONZE   │  brut
customers ───────► │ (Parquet) │
                   └────┬─────┘
                        │ Spark
                   ┌────▼─────┐
                   │ SILVER    │  nettoyé
                   │ (étoile)  │
                   └────┬─────┘
                        │ Spark SQL
                   ┌────▼─────┐
                   │ GOLD      │  KPIs
                   │ CA, RFM   │
                   └──────────┘
                        ▲
Kafka ─────────────────┘
(streaming)
```

### Étape 1 — Démarrer la stack

```bash
cd minio-meetup-tp
docker compose up -d

# Vérifier que tout est up :
docker compose ps
```

### Étape 2 — Explorer MinIO Console

1. Ouvrir **http://localhost:9001**
2. Login : `minioadmin` / `minioadmin`
3. Observer les 3 buckets pré-créés : **bronze, silver, gold**

### Étape 3 — Ingestion Bronze (via PySpark)

```python
# Connexion Spark → MinIO
spark = SparkSession.builder \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .getOrCreate()

# Lecture depuis PostgreSQL, écriture dans MinIO Bronze
df_orders = spark.read.jdbc(url=jdbc_url, table="northwind.orders")
df_orders.write \
    .mode("overwrite") \
    .partitionBy("_ingestion_date") \
    .parquet("s3a://bronze/orders/")
```

**Résultat** : 830 commandes brutes stockées dans `s3a://bronze/orders/`, partitionnées par date d'ingestion.

### 💭 Les contraintes techniques de la démo (ce que le code final masque)

Pour être transparent, la mise en place de la démo a nécessité de surmonter plusieurs difficultés de configuration :

**Le connecteur S3A avec Spark.** Il faut impérativement configurer `fs.s3a.path.style.access = true`, sans quoi Spark tente de résoudre `bronze.minio:9000` comme un sous-domaine DNS — ce qui échoue avec MinIO (contrairement à AWS S3 qui gère le virtual-hosted style). Ce point a provoqué des erreurs de type `UnknownHostException` complexes à diagnostiquer au départ.

**Les JARs Hadoop.** Spark a besoin des bons fichiers JAR du SDK AWS dans son classpath (`hadoop-aws-3.3.4.jar`, `aws-java-sdk-bundle-1.12.262.jar`). Sur une version standard de Spark, ils ne sont pas inclus par défaut et doivent être téléchargés manuellement dans `$SPARK_HOME/jars/`. Ils sont heureusement déjà intégrés dans l'image Docker `jupyter/pyspark-notebook`.

**Les fichiers XL.Meta et `_checkpoints`.** Lors de l'écriture de flux de streaming Spark vers MinIO, un dossier `_checkpoints` est créé pour gérer l'état de Spark. Ces dossiers sont indispensables pour la tolérance aux pannes du streaming, mais modifient la structure visible dans le bucket.

**Le Docker Compose : `condition: service_healthy`.** Le service `minio-init` doit impérativement attendre que MinIO soit prêt avant de tenter de créer les buckets. Sans ce healthcheck, le conteneur d'initialisation démarre trop tôt, la commande `mc alias set` échoue, et les buckets requis ne sont pas créés.

En résumé, bien que le code final soit simple, ces pièges de configuration illustrent la complexité réelle de l'intégration de ces technologies.

### Étape 4 — Transformation Silver

```python
# Lecture depuis Bronze
df_raw = spark.read.parquet("s3a://bronze/orders/")

# Nettoyage et enrichissement
df_silver = df_raw \
    .dropDuplicates(["order_id"]) \
    .withColumn("montant_net", col("unit_price") * col("quantity") * (1 - col("discount")))

# Écriture dans Silver
df_silver.write.mode("overwrite").parquet("s3a://silver/fact_orders/")
```

### Étape 5 — Streaming Kafka → MinIO

```python
# Producer : génère 200 commandes simulées dans Kafka
# Consumer Spark Structured Streaming :
df_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "telemetry_orders") \
    .load()

df_parsed = df_stream.select(
    from_json(col("value").cast("string"), schema).alias("data")
)

# Écriture en continu dans MinIO Bronze
df_parsed.writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", "s3a://bronze/kafka_orders/") \
    .option("checkpointLocation", "s3a://bronze/_checkpoints/kafka_orders/") \
    .start()
```

### Étape 6 — KPIs Gold

```sql
-- CA total
SELECT ROUND(SUM(montant_net), 2) AS ca_total
FROM silver.fact_orders;
-- Résultat : 1 265 793,04 €

-- Top 3 pays
SELECT ship_country, ROUND(SUM(montant_net), 2) AS ca
FROM silver.fact_orders
GROUP BY ship_country
ORDER BY ca DESC
LIMIT 3;
-- USA : 263 566,98 € | Germany : 244 640,20 € | Austria : 139 477,40 €
```

**Segmentation RFM** : 25 clients "Champions" identifiés, prêts pour une campagne marketing.

### Résultat final dans MinIO

```
MinIO Console (http://localhost:9001)
├── bronze/
│   ├── orders/           → 830 lignes (batch)
│   ├── customers/        → 91 clients
│   ├── products/         → 77 produits
│   └── kafka_orders/     → 200 commandes (streaming)
├── silver/
│   ├── dim_customers/    → nettoyé, dédoublonné
│   ├── dim_products/     → avec stock_status
│   └── fact_orders/      → avec montant_net
└── gold/
    ├── ca_total/         → 1 265 793,04 €
    ├── ca_by_country/    → classement pays
    └── rfm_segments/     → Champions, Fidèles, À risque, Perdus
```

---

### 8.6 Démo des fonctionnalités propres à MinIO

> **🎤 Style meetup** — Cette section est rédigée comme un script de démonstration live.
> Le présentateur tape les commandes en direct et commente les résultats.

---

#### 8.6.1 Versioning : l'historique illimité de vos objets

> *« Qui n'a jamais écrasé un fichier par erreur ? Avec le versioning MinIO, chaque modification est tracée. Regardez. »*

##### Prérequis : installer le client `mc`

```bash
# Téléchargement du binaire mc (MinIO Client)
wget https://dl.min.io/client/mc/release/linux-amd64/mc
chmod +x mc
sudo mv mc /usr/local/bin/

# Configuration de l'alias vers votre serveur MinIO
mc alias set local http://localhost:9000 minioadmin minioadmin
# Résultat attendu :
# Added `local` successfully.
```

##### Étape 1 — Créer un bucket avec versioning activé

```bash
# Création du bucket "demo-versioning"
mc mb local/demo-versioning
# Résultat : Bucket created successfully `local/demo-versioning`.

# Activation du versioning — C'EST LE MOMENT CLÉ
mc version enable local/demo-versioning
# Résultat : Versioning is enabled for `local/demo-versioning`.
```

> *« Ça y est. À partir de maintenant, chaque écrasement crée une nouvelle version au lieu de détruire l'ancienne. »*

##### Étape 2 — Uploader plusieurs versions d'un même fichier

```bash
# Version 1 : un fichier de configuration initial
echo "DATABASE_URL=postgresql://localhost:5432/v1" > config.env
mc cp config.env local/demo-versioning/config.env
# Résultat : config.env ... 45 B / 45 B ...

# Version 2 : on change l'URL de la BDD
echo "DATABASE_URL=postgresql://prod-server:5432/v2" > config.env
mc cp config.env local/demo-versioning/config.env
# Résultat : config.env ... 48 B / 48 B ...

# Version 3 : on ajoute des paramètres Redis
echo -e "DATABASE_URL=postgresql://prod-server:5432/v2\nREDIS_URL=redis://cache:6379" > config.env
mc cp config.env local/demo-versioning/config.env
# Résultat : config.env ... 90 B / 90 B ...
```

> *« Trois uploads. Un seul fichier visible. Mais les anciennes versions sont toujours là. »*

##### Étape 3 — Lister toutes les versions

```bash
# 🔍 La magie opère : on voit TOUTES les versions
mc ls --versions local/demo-versioning/config.env
```

**Résultat attendu :**

```
[2026-07-29 10:00:00 UTC]  45B STANDARD 5a3f8... v3  PUT config.env
[2026-07-29 09:59:30 UTC]  48B STANDARD 7b2e1... v2  PUT config.env
[2026-07-29 09:59:00 UTC]  45B STANDARD 9c1d4... v1  PUT config.env
```

> *« Trois versions. La v3 est la version courante, la v1 c'est notre configuration originale. »*

##### Étape 4 — Restaurer une version antérieure (rollback)

```bash
# On a supprimé Redis par erreur, on veut revenir à la v1 !
# Récupération de la v1 dans un fichier temporaire
mc cp --version-id "9c1d4..." local/demo-versioning/config.env config-restored.env
# (remplacer "9c1d4..." par le vrai version ID affiché par mc ls --versions)

cat config-restored.env
# Résultat :
# DATABASE_URL=postgresql://localhost:5432/v1

# Rollback : on ré-upload l'ancienne version comme version courante
mc cp config-restored.env local/demo-versioning/config.env
# Résultat : Nouvelle version v4 créée, identique à v1. Zéro perte de données.
```

> *« 🎉 Le rollback a pris 3 secondes. Pas de restore de backup, pas de snapshot à monter. Juste mc cp. »*

##### Étape 5 — Suspendre le versioning (optionnel)

```bash
# On peut suspendre sans supprimer l'historique existant
mc version suspend local/demo-versioning
# Résultat : Versioning is suspended for `local/demo-versioning`.
# ⚠️ Les nouvelles écritures n'auront plus de version (elles écraseront la version "null")
# ✅ Les versions existantes sont conservées
```

---

#### 8.6.2 Object Lock (WORM) : l'immutabilité légale

> *« Maintenant, le vrai sujet qui différencie MinIO d'un simple stockage : l'Object Lock.
> WORM = Write Once, Read Many. Une fois écrit, impossible de modifier ou supprimer avant la date d'expiration.
> C'est ce qu'utilisent les banques, les hôpitaux, pour la conformité réglementaire. »*

##### ⚠️ Prérequis important

> L'Object Lock ne peut être activé **qu'à la création du bucket**. Pas après. C'est une garantie de sécurité.

```bash
# Création d'un bucket AVEC Object Lock activé
mc mb --with-lock local/demo-worm
# Résultat : Bucket created successfully `local/demo-worm`.

# Configuration du mode de conformité par défaut (optionnel mais recommandé)
mc retention set --default compliance 30d local/demo-worm
# Résultat : Default retention set successfully on `local/demo-worm`.
# Tous les nouveaux objets auront une rétention de 30 jours par défaut.
```

##### Mode 1 — Mode Conformité (COMPLIANCE)

> *« Le mode le plus strict. Même l'admin root ne peut pas supprimer un objet verrouillé en mode compliance.
> La seule façon c'est d'attendre l'expiration. »*

```bash
# Création d'un fichier "contrat" sensible
echo "CONTRAT SIGNÉ — Confidentiel — Ne pas supprimer" > contrat_2026.txt

# Upload avec verrouillage en mode COMPLIANCE — rétention 365 jours
mc cp contrat_2026.txt local/demo-worm/contrats/contrat_2026.txt \
  --retention-mode compliance \
  --retention-duration 365d
# Résultat :
# contrat_2026.txt ... 51 B / 51 B ...
# Verrouillé jusqu'au 29 juillet 2027
```

> *« Et maintenant... voici ce qui se passe en tentant de supprimer le fichier. »*

```bash
# TENTATIVE DE SUPPRESSION — Ça va échouer ! 🔒
mc rm local/demo-worm/contrats/contrat_2026.txt
```

**Résultat attendu (ERREUR) :**

```
mc: <ERROR> Failed to remove `local/demo-worm/contrats/contrat_2026.txt`.
Access Denied.
Object is WORM protected and cannot be deleted until retention period expires.
```

> *« 👀 Le constat est clair : même avec des privilèges d'administrateur, il est impossible de supprimer ce fichier. C'est le principe du mode compliance.
> Le seul moyen de le supprimer avant l'échéance serait de détruire physiquement les disques.
> C'est la raison pour laquelle les régulateurs financiers imposent cette configuration. »*

##### Mode 2 — Mode Gouvernance (GOVERNANCE)

```bash
# Mode gouvernance : similaire, mais un utilisateur avec la permission
# "BypassGovernanceRetention" peut outrepasser le verrou

echo "Rapport trimestriel Q3" > rapport_q3.txt
mc cp rapport_q3.txt local/demo-worm/rapports/rapport_q3.txt \
  --retention-mode governance \
  --retention-duration 90d
# Résultat : Verrouillé 90 jours en mode gouvernance.

# Suppression simple — ÉCHEC
mc rm local/demo-worm/rapports/rapport_q3.txt
# ❌ Access Denied.

# Suppression avec bypass (nécessite la permission IAM BypassGovernanceRetention)
mc rm --bypass local/demo-worm/rapports/rapport_q3.txt
# ✅ Supprimé ! (Seulement si l'utilisateur a le droit de bypass)
```

##### Consultation du statut de rétention

```bash
# Voir le verrouillage d'un objet
mc stat local/demo-worm/contrats/contrat_2026.txt
```

**Résultat attendu :**

```
Name      : contrat_2026.txt
Size      : 51 B
Retention :
  Mode    : COMPLIANCE
  Until   : 2027-07-29T10:00:00Z
Legal Hold: OFF
```

##### Legal Hold : le verrouillage d'urgence

```bash
# Le Legal Hold est un "switch ON/OFF" indépendant de la rétention
# Il empêche toute suppression, même par une policy de cycle de vie
# Idéal pour geler un objet en cas d'investigation légale

mc legalhold set local/demo-worm/contrats/contrat_2026.txt
# Résultat : Legal hold enabled on `local/demo-worm/contrats/contrat_2026.txt`.

# Vérification
mc stat local/demo-worm/contrats/contrat_2026.txt | grep "Legal Hold"
# Legal Hold: ON

# Pour retirer le gel légal
mc legalhold clear local/demo-worm/contrats/contrat_2026.txt
# Legal Hold: OFF
```

> *« Legal Hold + Compliance Retention = verrou absolu. Même le cycle de vie automatique ne peut pas supprimer l'objet. »*

---

#### 8.6.3 Policies IAM : le contrôle d'accès granulaire

> *« MinIO n'est pas juste un bucket. C'est un serveur IAM complet.
> On va créer un utilisateur, lui donner accès à UN SEUL bucket, et rien d'autre. »*

##### Étape 1 — Créer un utilisateur

```bash
# Création de l'utilisateur "datascientist" via mc admin
mc admin user add local datascientist DataScience2026!
# Résultat : Added user `datascientist` successfully.

# L'utilisateur crée son propre alias mc
mc alias set local-ds http://localhost:9000 datascientist DataScience2026!
# Résultat : Added `local-ds` successfully.
```

> *« Pour l'instant, datascientist peut se connecter... mais il ne voit rien.
> Aucun bucket, aucun fichier. Il faut lui donner des permissions. »*

##### Étape 2 — Créer une Policy JSON

```bash
# Création de la policy "ds-bronze-access" en JSON
cat > /tmp/ds-bronze-policy.json << 'EOF'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:ListBucket"
      ],
      "Resource": [
        "arn:aws:s3:::bronze",
        "arn:aws:s3:::bronze/*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetBucketLocation"
      ],
      "Resource": [
        "arn:aws:s3:::bronze"
      ]
    }
  ]
}
EOF
```

> *« Traduction de la policy :
> - ✅ Lecture, écriture, suppression sur le bucket bronze
> - ✅ Lister le contenu du bucket bronze
> - ❌ AUCUN accès aux buckets silver, gold, ou demo-*
> - ❌ Impossible de créer/supprimer des buckets
> - ❌ Impossible de voir les autres utilisateurs
> C'est le principe du moindre privilège. »*

##### Étape 3 — Appliquer la policy

```bash
# Import de la policy dans MinIO
mc admin policy create local ds-bronze-only /tmp/ds-bronze-policy.json
# Résultat : Policy `ds-bronze-only` created.

# Attachement de la policy à l'utilisateur
mc admin policy attach local ds-bronze-only --user datascientist
# Résultat : Policy `ds-bronze-only` attached to user `datascientist`.
```

##### Étape 4 — Test : l'utilisateur voit-il ce qu'il doit voir ?

```bash
# En tant que datascientist, on liste les buckets accessibles
mc ls local-ds
```

**Résultat attendu :**

```
[2026-07-29 10:00:00 UTC]     0B bronze/
```

> *« Une seule ligne. Un seul bucket. Pas de silver, pas de gold, pas de demo-worm.
> Le principe du moindre privilège appliqué en 3 commandes. »*

```bash
# Test : lire un fichier dans bronze → ✅ OK
mc cp local-ds/bronze/orders/part-00000.parquet /tmp/test.parquet
# Résultat : Fichier téléchargé avec succès.

# Test : écrire dans silver → ❌ REFUSÉ
mc cp /tmp/test.parquet local-ds/silver/test.parquet
# Résultat :
# mc: <ERROR> Failed to copy. Access Denied.
# L'utilisateur `datascientist` n'a pas la permission s3:PutObject sur silver.

# Test : lister les buckets → ne voit que bronze
mc ls local-ds
# bronze/ — et c'est tout.
```

##### Étape 5 — Bonus : Policy pré-construites MinIO

```bash
# MinIO fournit des policies intégrées prêtes à l'emploi
mc admin policy list local

# readwrite — lecture + écriture sur tous les buckets
# readonly  — lecture seule sur tous les buckets
# writeonly — écriture seule (pas de lecture, idéal pour les logs)
# consoleAdmin — accès complet à la Console Web

# Exemple : donner les droits readonly à un stagiaire
mc admin user add local stagiaire Stage2026!
mc admin policy attach local readonly --user stagiaire
# ✅ Le stagiaire peut tout LIRE, mais rien MODIFIER.
```

##### 🎭 Policy conditionnelle avancée (bonus meetup)

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::bronze/*"],
      "Condition": {
        "IpAddress": {
          "aws:SourceIp": "192.168.1.0/24"
        }
      }
    }
  ]
}
```

> *« Avec cette policy, l'utilisateur ne peut lire les données QUE depuis le réseau du bureau.
> Depuis chez lui en VPN ? Refusé. Depuis un café ? Refusé. C'est du zero-trust. »*

---

#### 8.6.4 Performance Benchmark : mesurer le débit réel

> *« Assez parlé de fonctionnalités. Parlons performance.
> MinIO est écrit en Go, optimisé pour le multi-thread, et capable de saturer du 100 Gbps.
> On va le mesurer, là, maintenant. »*

##### Méthode 1 — `mc cp` chronométré (simple et fiable)

```bash
# Génération d'un fichier de test de 1 Go
dd if=/dev/urandom of=test_1gb.bin bs=1M count=1024 2>/dev/null
echo "✅ Fichier de 1 Go généré"

# BENCHMARK UPLOAD : mesure du temps d'upload vers MinIO
echo "📤 Test d'upload 1 Go..."
time mc cp test_1gb.bin local/demo-perf/upload/test_1gb.bin

# Résultat typique (sur SSD NVMe local) :
# real    0m2.847s   →  ~360 Mo/s
# (sur réseau 1 Gbps) :
# real    0m9.100s   →  ~112 Mo/s
```

```bash
# BENCHMARK DOWNLOAD : mesure du temps de download
echo "📥 Test de download 1 Go..."
time mc cp local/demo-perf/upload/test_1gb.bin /tmp/downloaded_1gb.bin

# Résultat typique (SSD NVMe local) :
# real    0m2.103s   →  ~487 Mo/s
```

```bash
# BENCHMARK MULTI-FICHIERS : des milliers de petits fichiers
echo "📦 Test multi-fichiers : génération de 1000 fichiers de 1 Mo..."
mkdir -p /tmp/smallfiles
for i in $(seq 1 1000); do
  dd if=/dev/urandom of=/tmp/smallfiles/file_$i.bin bs=1M count=1 2>/dev/null
done

echo "📤 Upload des 1000 fichiers (1 Go total)..."
time mc cp --recursive /tmp/smallfiles/ local/demo-perf/multifiles/
# Résultat typique (SSD) :
# real    0m3.200s   →  ~320 Mo/s
```

> *« MinIO est excellent en multi-fichiers car il traite les requêtes en parallèle. »*

##### Méthode 2 — `mc admin trace` (monitoring temps réel)

```bash
# Dans un terminal séparé, ouvrir le monitoring des requêtes
# (Ctrl+C pour arrêter)
mc admin trace local
```

**Résultat attendu (pendant l'upload) :**

```
PUT demo-perf/upload/test_1gb.bin
Time: 2026-07-29T10:01:23Z
Duration: 2.847s
Size: 1.07 GB
Status: 200 OK
```

> *« Chaque requête est tracée avec sa durée et sa taille. Idéal pour debugger les lenteurs. »*

##### Méthode 3 — S3 Benchmark avec `warp` (outil officiel MinIO)

```bash
# Installation de warp (l'outil de benchmark officiel MinIO)
wget https://github.com/minio/warp/releases/latest/download/warp_linux_amd64
chmod +x warp_linux_amd64
sudo mv warp_linux_amd64 /usr/local/bin/warp

# Benchmark complet : GET + PUT + DELETE mix
warp mixed --host=localhost:9000 --access-key=minioadmin \
  --secret-key=minioadmin --bucket=demo-perf --duration=30s

# Résultat typique (SSD NVMe, 4 threads) :
# ─────────────────────────────────────────
# Operation: PUT
# Throughput: 4.2 GiB/s
# Operations: 1523 ops/s
# Average:    2.1 ms/op
# ─────────────────────────────────────────
# Operation: GET
# Throughput: 5.8 GiB/s
# Operations: 2104 ops/s
# Average:    1.5 ms/op
```

> *« 5.8 GiB/s en lecture. C'est plus rapide que ce que votre disque peut écrire.
> MinIO n'est pas le bottleneck — c'est votre matériel. »*

##### Résumé des perfs attendues

| Scénario | Débit attendu | Bottleneck |
|---|---|---|
| Localhost SSD NVMe | 300-500 Mo/s | CPU/Disk |
| Réseau 1 Gbps | ~110 Mo/s | Réseau |
| Réseau 10 Gbps | ~800-1000 Mo/s | TCP overhead |
| Multi-fichiers (1000×1MB) | ~320 Mo/s | IOPs disque |
| `warp` mixed (SSD NVMe) | 4-6 GiB/s | Disque |

---

#### 8.6.5 Event Notifications : MinIO réactif

> *« Dernière démo : les notifications d'événements.
> MinIO peut envoyer une notification à chaque fois qu'un objet est créé, modifié, ou supprimé.
> C'est la brique manquante pour un pipeline data entièrement événementiel. »*

##### Architecture de la démo

```
┌─────────┐    PUT objet     ┌──────────┐    webhook POST    ┌──────────────┐
│  Client  │ ──────────────► │  MinIO   │ ────────────────►  │  Webhook.site │
│  (mc cp) │                 │  (S3)    │   (notification)   │  ou Kafka     │
└─────────┘                 └──────────┘                    └──────────────┘
```

##### Prérequis : un endpoint de réception

```bash
# Option A — Démarrer un serveur webhook minimal en local (netcat)
# Dans un terminal séparé :
nc -lk 9999

# Option B — Utiliser webhook.site (pas de setup local)
# Aller sur https://webhook.site, copier l'URL unique générée
# Exemple : https://webhook.site/xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx

# Option C — Kafka (si disponible dans la stack Docker)
# Le topic sera créé automatiquement
```

##### Configuration du webhook (Option B — webhook.site)

```bash
# Remplacer WEBHOOK_URL par votre URL webhook.site
# Configuration de la notification
mc event add local/demo-perf arn:minio:sqs::PRIMARY:webhook \
  --event put,delete \
  --webhook https://webhook.site/xxxxxxxx-xxxx
# Résultat : Successfully added event notification.

# Voir les événements configurés
mc event list local/demo-perf
# arn:minio:sqs::PRIMARY:webhook   s3:ObjectCreated:Put,s3:ObjectRemoved:Delete   ✔
```

##### Test de la notification

```bash
# Création d'un fichier — le webhook doit recevoir une notification
echo "Nouveau rapport de ventes" > rapport_20260729.txt
mc cp rapport_20260729.txt local/demo-perf/rapports/rapport_20260729.txt

# Résultat : Sur webhook.site, on voit apparaître un POST avec :
```

**Corps de la notification reçue (JSON) :**

```json
{
  "EventName": "s3:ObjectCreated:Put",
  "Key": "demo-perf/rapports/rapport_20260729.txt",
  "Records": [
    {
      "eventVersion": "2.0",
      "eventSource": "minio:s3",
      "eventTime": "2026-07-29T10:05:00Z",
      "eventName": "s3:ObjectCreated:Put",
      "s3": {
        "bucket": {
          "name": "demo-perf",
          "ownerIdentity": { "principalId": "minioadmin" }
        },
        "object": {
          "key": "rapports/rapport_20260729.txt",
          "size": 29,
          "eTag": "abc123def456",
          "contentType": "text/plain"
        }
      }
    }
  ]
}
```

> *« Regardez ce JSON. Il contient le nom du bucket, la clé de l'objet, sa taille, le timestamp.
> Avec ça, on peut déclencher automatiquement un job Spark, une fonction Lambda, un pipeline CI/CD. »*

```bash
# Test suppression — même mécanisme
mc rm local/demo-perf/rapports/rapport_20260729.txt
# Résultat : Nouveau POST sur webhook.site avec eventName: "s3:ObjectRemoved:Delete"
```

##### Configuration Kafka (si Kafka est dans la stack Docker)

```bash
# Si votre docker-compose inclut Kafka, utilisez cette config à la place :
mc event add local/demo-perf arn:minio:sqs::PRIMARY:kafka \
  --event put,delete,get \
  --kafka-brokers localhost:9092 \
  --kafka-topic minio-events
# Résultat : Successfully added event notification.
```

> *« Tous les événements PUT/DELETE/GET du bucket demo-perf sont maintenant streamés dans Kafka.
> Spark Structured Streaming peut les consommer en temps réel. »*

##### Filtrage avancé par préfixe/suffixe

```bash
# Notification UNIQUEMENT pour les fichiers Parquet dans le dossier "bronze/orders/"
mc event add local/bronze arn:minio:sqs::PRIMARY:kafka \
  --event put \
  --prefix "orders/" \
  --suffix ".parquet" \
  --kafka-brokers localhost:9092 \
  --kafka-topic minio-parquet-events
# Résultat : Seuls les nouveaux fichiers .parquet dans bronze/orders/ déclenchent une notif.
```

##### Liste complète des événements supportés

```bash
# Tous les événements que MinIO peut notifier :
mc event add local/demo-perf arn:minio:sqs::PRIMARY:webhook \
  --event put,delete,get,head,replication,ilm,scanner
```

| Événement | Déclencheur |
|---|---|
| `put` | Objet créé ou modifié |
| `delete` | Objet supprimé |
| `get` | Objet lu (⚠️ peut générer beaucoup de notifications) |
| `head` | Métadonnées consultées |
| `replication` | Objet répliqué vers un autre site |
| `ilm` | Cycle de vie (expiration/transition) appliqué |
| `scanner` | Objet détecté/modifié par le scanner d'intégrité |

##### Suppression d'une notification

```bash
# Nettoyage — retirer la notification webhook
mc event remove local/demo-perf arn:minio:sqs::PRIMARY:webhook
# Résultat : Successfully removed.
```

---

##### 🎬 Bonus Démo Live — Le combo ultime

> *« Pour finir en beauté, voici le pipeline complet que vous pouvez construire : »*

```bash
# 1. Un fichier arrive dans Bronze
mc cp ventes_20260729.csv local/bronze/raw/ventes_20260729.csv

# ⚡ MinIO envoie une notification Kafka

# 2. Spark Structured Streaming consomme l'événement
# → parse le CSV → nettoie → enrichit → écrit dans Silver

# 3. MinIO envoie une deuxième notification Kafka

# 4. Un job dbt ou Spark SQL s'exécute
# → agrège les données → écrit dans Gold

# 5. MinIO envoie une troisième notification

# 6. Une API ou un dashboard Metabase/Superset
# → lit les données Gold → met à jour les graphiques

# 🎯 Temps total : < 60 secondes de bout en bout.
```

> *« Et tout ça, sans un seul `cron`, sans polling, sans `while true`.
> C'est du pipeline 100% événementiel. Chaque brique réagit à l'événement précédent.
> C'est ça, la puissance de MinIO couplé à Kafka et Spark. »*

##### Checklist Démo Meetup

Avant le meetup, vérifier :

- [ ] `mc alias set local http://localhost:9000 minioadmin minioadmin` fonctionnel
- [ ] Bucket `demo-versioning` créé avec `mc version enable`
- [ ] 3 versions d'un fichier uploadées et vérifiables via `mc ls --versions`
- [ ] Bucket `demo-worm` créé avec `--with-lock`, objet verrouillé en mode compliance
- [ ] Utilisateur `datascientist` créé avec policy `ds-bronze-only`
- [ ] Test `mc cp` vers silver → Access Denied (c'est le moment "wow" de la démo)
- [ ] `warp` installé pour le benchmark (ou fallback `time dd + mc cp`)
- [ ] Un endpoint webhook prêt (webhook.site ou `nc -lk 9999` local)
- [ ] `mc event add` configuré et testé (créer un fichier → vérifier la notification reçue)

---

## 9. Conclusion

### Ce qu'il faut retenir

MinIO n'est pas juste un "S3 open source de plus". C'est devenu **le standard de facto pour le stockage objet auto-hébergé**, et particulièrement :

1. **Pour les Data Lakes** : architecture Medallion, formats ouverts (Parquet, Iceberg), compatibilité totale avec Spark/Trino/Presto
2. **Pour l'IA** : stockage hautes performances pour les datasets et checkpoints, adoption croissante
3. **Pour éviter le vendor lock-in** : même API que S3, mais vos données restent chez vous

### MinIO en 3 chiffres

| Métrique | Valeur |
|---|---|
| **Performance** | Jusqu'à 1,2 Go/s par nœud |
| **Durabilité** | 99,999999999% (11 neufs) |
| **Temps de déploiement** | < 5 minutes avec Docker |

### 💭 Synthèse de l'apprentissage de MinIO

Au-delà de la fiche technique, l'étude de cette technologie permet de dégager trois enseignements clés :

**1. Le stockage objet est le socle des architectures modernes.** Auparavant, Spark, Kafka et dbt apparaissaient comme des briques isolées. L'architecture globale montre désormais leur complémentarité : les données arrivent par flux ou par lot, Spark les traite, et le stockage final s'effectue dans des buckets MinIO dans des formats ouverts. Ce socle assure la cohérence de l'ensemble. Sans une couche de stockage robuste, le traitement perd son efficacité.

**2. La qualité des solutions open source matures.** MinIO s'impose par sa légèreté, sa rapidité et une implémentation de l'API S3 si fidèle qu'il est possible de l'interconnecter avec n'importe quel outil compatible sans friction. Cela en fait une option de choix pour des projets d'infrastructure cherchant à optimiser les coûts.

**3. La simplicité comme pilier d'architecture.** Un binaire unique, aucune dépendance externe, un stockage direct sur le système de fichiers. L'absence de base de données interne ou de NameNode simplifie grandement l'exploitation. Dans des écosystèmes data parfois surchargés, cette approche minimaliste rappelle que l'efficacité ne nécessite pas de complexité excessive.

### Pour aller plus loin

- 📖 [Documentation officielle](https://min.io/docs)
- 🐙 [GitHub](https://github.com/minio/minio)
- 🎓 [MinIO Learning Hub](https://www.min.io/topics)
- 📊 [Data & AI Landscape 2025](https://mattturck.com/data2025/)

---

> *"MinIO is the world's fastest object storage system."* — La promesse est ambitieuse, mais après ce tour d'horizon, on comprend pourquoi des entreprises comme WeChat, Walmart et Robinhood leur font confiance.

---

## 10. Sources et Références

### 📖 Documentation officielle MinIO

| Ressource | URL |
|---|---|
| Documentation officielle | [https://docs.min.io/](https://docs.min.io/) |
| Site officiel MinIO | [https://min.io/](https://min.io/) |
| Dépôt GitHub | [https://github.com/minio/minio](https://github.com/minio/minio) |
| Image Docker officielle | [https://hub.docker.com/r/minio/minio](https://hub.docker.com/r/minio/minio) |
| MinIO AIStor — S3 Express API | [https://www.min.io/product/aistor/s3-express-api](https://www.min.io/product/aistor/s3-express-api) |
| Communiqué AIStor + S3 Express (mai 2025) | [https://www.min.io/press/minio-aistor-sets-new-standard-for-ai-and-data-intensive-workloads-with-industry-first-aws-s3-express-api-support](https://www.min.io/press/minio-aistor-sets-new-standard-for-ai-and-data-intensive-workloads-with-industry-first-aws-s3-express-api-support) |
| Blog MinIO (enquêtes, benchmarks, annonces) | [https://www.min.io/blog](https://www.min.io/blog) |

### 📊 Sources des statistiques citées

| Statistique | Source |
|---|---|
| ⭐ 89 000 stars GitHub (juin 2026) | [GitHub — minio/minio](https://github.com/minio/minio) |
| 🐳 1 milliard+ pulls Docker | [Docker Hub — minio/minio](https://hub.docker.com/r/minio/minio) |
| 📈 "41% des entreprises utilisent ou prévoient le stockage objet pour l'IA" | [Enquête annuelle MinIO sur le stockage objet (2024)](https://www.min.io/blog) |
| 🗺️ Écosystème Data & AI (positionnement marché) | [Matt Turck — Data & AI Landscape 2025](https://mattturck.com/data2025/) |
| 🏢 Cas clients (WeChat, Walmart, Robinhood) | [MinIO — Customers](https://min.io/customers) |
| 🚀 Performances (Erasure Coding) | [Documentation MinIO — Erasure Coding](https://docs.min.io/) |

### 🔧 Outils et technologies concurrents

| Technologie | URL officielle |
|---|---|
| **AWS S3** | [https://aws.amazon.com/s3/](https://aws.amazon.com/s3/) |
| **Ceph** | [https://ceph.io/](https://ceph.io/) |
| **Apache HDFS** | [https://hadoop.apache.org/](https://hadoop.apache.org/) |
| **Garage** | [https://garagehq.deuxfleurs.fr/](https://garagehq.deuxfleurs.fr/) |
| **SeaweedFS** | [https://github.com/seaweedfs/seaweedfs](https://github.com/seaweedfs/seaweedfs) |
| **OpenStack Swift** | [https://wiki.openstack.org/wiki/Swift](https://wiki.openstack.org/wiki/Swift) |

### 🔗 Outils de l'écosystème mentionnés

| Technologie | URL |
|---|---|
| Apache Spark | [https://spark.apache.org/](https://spark.apache.org/) |
| Apache Kafka | [https://kafka.apache.org/](https://kafka.apache.org/) |
| Trino | [https://trino.io/](https://trino.io/) |
| PostgreSQL | [https://www.postgresql.org/](https://www.postgresql.org/) |
| dbt | [https://www.getdbt.com/](https://www.getdbt.com/) |
| Elasticsearch | [https://www.elastic.co/](https://www.elastic.co/) |
| Docker | [https://www.docker.com/](https://www.docker.com/) |
| Kubernetes | [https://kubernetes.io/](https://kubernetes.io/) |
| Helm | [https://helm.sh/](https://helm.sh/) |
| boto3 (SDK Python AWS) | [https://github.com/boto/boto3](https://github.com/boto/boto3) |

### 📐 Formats et standards

| Technologie | URL |
|---|---|
| Apache Parquet | [https://parquet.apache.org/](https://parquet.apache.org/) |
| Apache Iceberg | [https://iceberg.apache.org/](https://iceberg.apache.org/) |
| Delta Lake | [https://delta.io/](https://delta.io/) |

### 📚 Ressources complémentaires

| Ressource | URL |
|---|---|
| MinIO Learning Hub (tutoriels, webinars) | [https://www.min.io/topics](https://www.min.io/topics) |
| Documentation Kubernetes | [https://kubernetes.io/docs/](https://kubernetes.io/docs/) |
| Architecture Data Lakehouse (article Databricks) | [https://www.databricks.com/blog/2021/06/01/what-is-a-data-lakehouse.html](https://www.databricks.com/blog/2021/06/01/what-is-a-data-lakehouse.html) |
| Medallion Architecture (Databricks) | [https://www.databricks.com/glossary/medallion-architecture](https://www.databricks.com/glossary/medallion-architecture) |

---

## Annexe : Fiche récapitulative

```
┌─────────────────────────────────────────────────────────────┐
│                      MINIO — FICHE TECHNIQUE                │
├─────────────────────────────────────────────────────────────┤
│ 🏷️  Nom          │ MinIO                                   │
│ 📅 Création      │ 2014                                    │
│ 🔓 Licence       │ AGPLv3                                  │
│ 🔧 Langage       │ Go                                      │
│ 📦 Type          │ Stockage objet S3-compatible            │
│ 🐳 Docker Pulls  │ 1 milliard+                             │
│ ⭐ GitHub Stars  │ 89 000+                                 │
├─────────────────────────────────────────────────────────────┤
│ 🎯 Cas d'usage   │ Data Lake, AI/ML, Backup, Cloud Hybride │
│ ⚡ Performance    │ ~1 Go/s (NVMe)                          │
│ 🛡️ Tolérance     │ Erasure Coding EC:8 (8 pannes / 16)     │
│ 🔗 API           │ S3 (AWS Signature V2/V4)                │
│ 🖥️  UI            │ Console Web (port 9001)                 │
│ 🐳 Déploiement   │ Docker, K8s (Operator/Helm), Bare metal │
├─────────────────────────────────────────────────────────────┤
│ ✅ Forces        │ Performance, simplicité, S3 compat      │
│ ❌ Faiblesses     │ Objet uniquement, licence AGPL         │
├─────────────────────────────────────────────────────────────┤
│ 🆚 vs S3         │ Même API, mais vous gardez le contrôle  │
│ 🆚 vs Ceph       │ Plus simple, mais moins de features     │
│ 🆚 vs HDFS       │ Plus moderne, API standard              │
└─────────────────────────────────────────────────────────────┘
```
