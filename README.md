# 🛍 Pipeline de Procurement 

[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat&logo=docker&logoColor=white)](https://www.docker.com/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-336791?style=flat&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Hadoop](https://img.shields.io/badge/Hadoop-3.2.1-FF9900?style=flat&logo=apache&logoColor=white)](https://hadoop.apache.org/)
[![Presto](https://img.shields.io/badge/Presto-SQL-5890FF?style=flat&logo=presto&logoColor=white)](https://prestodb.io/)
[![Airflow](https://img.shields.io/badge/Airflow-2.x-017CEE?style=flat&logo=apache-airflow&logoColor=white)](https://airflow.apache.org/)

> **Projet académique Big Data** - Automatisation complète du processus d'approvisionnement centralisé en utilisant des technologies distribuées modernes.

Un système de bout-en-bout qui transforme les données brutes de points de vente et d'entrepôts en commandes optimisées pour les fournisseurs. Construit avec une architecture de data lake sur HDFS, des requêtes fédérées via Presto, et une orchestration robuste avec Apache Airflow.

---

##  Navigation Rapide

- [Vue d'ensemble](#-vue-densemble)
- [Architecture Technique](#-architecture-technique)
- [Stack Technologique](#-stack-technologique)
- [Structure du Projet](#-structure-du-projet)
- [Installation & Démarrage](#-installation--démarrage)
- [Guide d'Utilisation](#-guide-dutilisation)
- [Flux de Données](#-flux-de-données)
- [Détails du Pipeline](#-détails-du-pipeline)
- [Monitoring & Administration](#-monitoring--administration)
- [Outils d'Analyse](#-outils-danalyse)
- [Résolution de Problèmes](#-résolution-de-problèmes)
- [Contributions](#-contributions)

---

## 🎯 Vue d'ensemble

### Problématique

Dans un réseau de distribution avec plusieurs points de vente et entrepôts, la gestion manuelle des commandes fournisseurs devient rapidement complexe et source d'erreurs. Ce projet propose une solution automatisée et scalable.

### Solution

Un pipeline de données moderne qui :
- 📊 Collecte les transactions de 5 points de vente quotidiennement
- 🏭 Agrège les niveaux de stock de 3 entrepôts
- 🤖 Calcule automatiquement les besoins nets par produit
- 📦 Génère des commandes optimisées pour 10 fournisseurs
- ✅ Valide la qualité des données à chaque étape
- 📝 Archive l'historique complet pour audit

### Fonctionnalités Clés

- **🔄 Approvisionnement Centralisé** : Une seule règle de réapprovisionnement par SKU pour tous les entrepôts
- **📊 Stockage Big Data** : Data lake basé sur HDFS avec partitionnement temporel
- **🚀 Requêtes Fédérées** : Presto joint les données HDFS avec les métadonnées PostgreSQL en temps réel
- **⏰ Orchestration Automatisée** : DAG Airflow planifié quotidiennement à 22h00
- **✅ Validation Continue** : Contrôles automatiques (mapping fournisseurs, pics de demande, doublons)
- **📈 Traçabilité Complète** : Logging exhaustif des exceptions et métriques d'exécution
- **🐳 Infrastructure Conteneurisée** : Déploiement en une commande avec 9 services Docker
- **📂 Conservation Historique** : Données partitionnées par date pour analyses rétrospectives

---

## 🏗️ Architecture Technique

### Diagramme du Système

```
┌──────────────────────────────────────────────────────────────────┐
│                        SOURCES DE DONNÉES                         │
├──────────────────┬───────────────────┬───────────────────────────┤
│  Systèmes POS    │  Stock Entrepôts  │  Données Maîtres (PgSQL) │
│  (5 magasins)    │  (3 entrepôts)    │  • Produits (100 SKUs)   │
│  Commandes/jour  │  Snapshots/jour   │  • Fournisseurs (10)     │
│                  │                   │  • Entrepôts (3)         │
└────────┬─────────┴─────────┬─────────┴──────────┬───────────────┘
         │                   │                    │
         ▼                   ▼                    ▼
┌──────────────────────────────────────────────────────────────────┐
│                      COUCHE STOCKAGE                              │
├────────────────────────────────┬─────────────────────────────────┤
│  Data Lake HDFS                │  PostgreSQL OLTP                │
│  • /raw/orders/YYYY-MM-DD/     │  • products                     │
│  • /raw/stock/YYYY-MM-DD/      │  • suppliers                    │
│  • /processed/aggregated/      │  • warehouses                   │
│  • /output/supplier_orders/    │  • replenishment_rules          │
│  • /logs/exceptions/           │  • supplier_products            │
└──────────────┬─────────────────┴─────────────────────────────────┘
               │
               ▼
┌──────────────────────────────────────────────────────────────────┐
│                    MOTEUR DE REQUÊTES                             │
│  Presto (SQL Distribué)                                           │
│  • Connecteur Hive → HDFS                                         │
│  • Connecteur PostgreSQL → Données Maîtres                        │
│  • JOIN fédéré entre sources hétérogènes                          │
└──────────────────────────┬───────────────────────────────────────┘
                           │
                           ▼
┌──────────────────────────────────────────────────────────────────┐
│                  COUCHE ORCHESTRATION                             │
│  Apache Airflow                                                   │
│  • DAG planifié (22:00 quotidien)                                │
│  • Pipeline 7 tâches                                              │
│  • Gestion des retries & alertes                                 │
└──────────────────────────┬───────────────────────────────────────┘
                           │
                           ▼
┌──────────────────────────────────────────────────────────────────┐
│                         SORTIE                                    │
│  Commandes Fournisseurs (CSV)                                     │
│  • Local: /data/output/supplier_orders/                           │
│  • HDFS: /procurement/output/supplier_orders/                     │
└──────────────────────────────────────────────────────────────────┘
```

### Services Docker (9 conteneurs)

| Service | Conteneur | Port | Description |
|---------|-----------|------|-------------|
| **PostgreSQL Principal** | `procurement_postgres` | 5433 | Base de données maîtres (produits, fournisseurs, règles) |
| **HDFS NameNode** | `namenode` | 9870, 9000 | Métadonnées HDFS & coordination du cluster |
| **HDFS DataNode** | `datanode` | - | Stockage physique des blocs HDFS |
| **Client Hadoop** | `hadoop_client` | - | Accès CLI avec montages volumes |
| **Presto** | `presto` | 8080 | Moteur de requêtes SQL distribuées |
| **PostgreSQL Airflow** | `airflow_postgres` | 5434 | Métadonnées Airflow |
| **Airflow Webserver** | `airflow_webserver` | 8081 | Interface Web (admin/admin) |
| **Airflow Scheduler** | `airflow_scheduler` | - | Planification & exécution des tâches |
| **Airflow Init** | `airflow_init` | - | Configuration initiale DB (sort après) |

---

## 🛠️ Stack Technologique

### Stockage & Traitement
- **Hadoop HDFS 3.2.1** - Système de fichiers distribué pour data lake
- **Presto** - Moteur SQL fédéré (connecteurs Hive + PostgreSQL)
- **PostgreSQL 15** - Base OLTP pour données de référence
- **PostgreSQL 13** - Métadonnées Airflow

### Orchestration & Monitoring
- **Apache Airflow 2.x** - Orchestration de workflows avec UI Web
- **Docker Compose** - Déploiement multi-conteneurs

### Développement
- **Python 3.9+** - Génération de données, scripts pipeline
- **psycopg2** - Adaptateur PostgreSQL
- **hdfs dfs** - Commandes CLI Hadoop

---

## 📁 Structure du Projet

```
procurement-pipeline/
├── 📂 airflow/                          # Orchestration Apache Airflow
│   ├── dags/
│   │   └── procurement_pipeline_dag.py  # DAG principal (7 tâches, 22h00)
│   ├── logs/                            # Logs d'exécution des tâches
│   └── plugins/                         # Plugins Airflow personnalisés
│
├── 📂 scripts/                          # Scripts utilitaires
│   ├── data_generation/                 # Générateurs de données test
│   │   ├── generate_all_data.py         # Script maître (param --date)
│   │   ├── generate_suppliers.py        # 10 fournisseurs
│   │   ├── generate_products.py         # 100 produits
│   │   ├── generate_warehouses.py       # 3 entrepôts
│   │   ├── generate_orders.py           # Commandes POS (5 magasins)
│   │   ├── generate_stock.py            # Snapshots stock entrepôts
│   │   └── generate_replenishment_rules.py  # 100 règles centralisées
│   ├── upload_to_hdfs.py                # Automatisation upload HDFS
│   ├── setup_hdfs.sh                    # Initialisation répertoires HDFS
│   └── setup_hdfs.ps1                   # Version Windows
│
├── 📂 docker/                           # Infrastructure Docker
│   ├── docker-compose.yml               # 9 services en un fichier
│   └── presto/
│       └── catalog/
│           ├── hive.properties          # Config connecteur HDFS
│           └── postgresql.properties    # Config connecteur PostgreSQL
│
├── 📂 database/                         # Schémas base de données
│   ├── schema.sql                       # DDL tables PostgreSQL
│   └── db_connection.py                 # Utilitaires connexion
│
├── 📂 config/                           # Configuration
│   ├── config.py                        # Configs DB & HDFS
│   └── .env.example                     # Template variables env
│
├── 📂 data/                             # Répertoire données local (gitignored)
│   ├── raw/
│   │   ├── orders/YYYY-MM-DD/           # Fichiers JSONL commandes POS
│   │   └── stock/YYYY-MM-DD/            # Fichiers JSONL snapshots stock
│   ├── processed/                       # Résultats intermédiaires
│   ├── output/
│   │   └── supplier_orders/             # Sorties CSV finales
│   └── logs/                            # Logs exécution pipeline
│
├── 📂 sql/                              # Requêtes SQL
│   
│
├── 📄 requirements.txt                  # Dépendances Python
├── 📄 .gitignore                        # Exclusions Git
└── 📄 README.md                         # Ce fichier
```

---

## 🚀 Installation & Démarrage

### Prérequis

- **Docker** et **Docker Compose** installés ([guide d'installation](https://docs.docker.com/get-docker/))
- **Python 3.9+** installé ([télécharger Python](https://www.python.org/downloads/))
- **8GB RAM minimum** (recommandé: 16GB)
- **10GB espace disque** pour les volumes Docker

### Installation en 6 Étapes

#### 1. Cloner le Repository

```bash
git clone https://github.com/med-ta9i/producement.git
cd procurement
```

#### 2. Installer les Dépendances Python

```bash
pip install -r requirements.txt
```

#### 3. Configurer les Variables d'Environnement

```bash
# Linux/Mac
cp .env.example .env

# Windows PowerShell
Copy-Item .env.example .env
```

> 💡 **Note** : Les valeurs par défaut fonctionnent pour le développement local. Pour la production, modifiez les mots de passe dans `.env`

#### 4. Démarrer Tous les Services

```bash
cd docker
docker-compose up -d
```

#### 5. Attendre la Disponibilité des Services

```bash
# Vérifier le statut (~2 minutes)
docker-compose ps

# Tous les services doivent afficher "healthy" ou "Up"
```

#### 6. Initialiser les Répertoires HDFS

```bash
cd ..

# Linux/Mac
bash scripts/setup_hdfs.sh

# Windows PowerShell
docker exec hadoop_client hdfs dfs -mkdir -p /procurement/raw/orders /procurement/raw/stock /procurement/processed/aggregated_orders /procurement/processed/net_demand /procurement/output/supplier_orders /procurement/logs/exceptions
```

✅ **Votre environnement est prêt !**

---

## 📖 Guide d'Utilisation

### Étape 1 : Générer les Données de Test

Créez des données opérationnelles pour une date spécifique :

```bash
# Générer pour aujourd'hui
python scripts/data_generation/generate_all_data.py

# Générer pour une date spécifique
python scripts/data_generation/generate_all_data.py --date 2026-01-14
```

**Résultat :**
- `data/raw/orders/2026-01-14/` → 5 fichiers JSONL (commandes POS)
- `data/raw/stock/2026-01-14/` → 3 fichiers JSONL (snapshots stock entrepôts)

### Étape 2 : Charger les Données sur HDFS

```bash
# Charger les données d'aujourd'hui
python scripts/upload_to_hdfs.py

# Charger une date spécifique
python scripts/upload_to_hdfs.py --date 2026-01-14
```

**Structure HDFS Créée :**
```
/procurement/
├── raw/
│   ├── orders/2026-01-14/
│   │   ├── orders_store_001.json
│   │   ├── orders_store_002.json
│   │   └── ...
│   └── stock/2026-01-14/
│       ├── stock_WH001.json
│       └── ...
├── processed/
│   ├── aggregated_orders/
│   └── net_demand/
├── output/
│   └── supplier_orders/
└── logs/
    └── exceptions/
```

### Étape 3 : Exécuter le Pipeline

**Option A : Apache Airflow (Recommandé pour production)**

1. Accéder à l'interface Airflow : http://localhost:8081
2. Se connecter : `admin` / `admin`
3. Activer le DAG `procurement_pipeline`
4. Déclencher manuellement ou attendre l'exécution planifiée (22h00)

**Option B : Script Python (Tests rapides)**

```bash
python airflow/dags/procurement_pipeline_dag.py
```

### Étape 4 : Analyser les Résultats

```bash
# Utiliser l'outil d'analyse intégré
python scripts/analyze_data.py
```

**Affichage :**
- ✅ Résumé des données maîtres PostgreSQL
- ✅ Vue d'ensemble des données HDFS (commandes & stock)
- ✅ Analyse combinée (top produits avec infos fournisseurs)

### Étape 5 : Consulter les Commandes Fournisseurs

```bash
# Sortie locale
cat data/output/supplier_orders/supplier_orders_20260114.csv

# Sortie HDFS
docker exec hadoop_client hdfs dfs -cat /procurement/output/supplier_orders/supplier_orders_20260114.csv
```

**Format CSV :**
```csv
supplier_code,supplier_name,sku,product_name,net_demand,case_size,order_quantity
SUP001,Tech Supplies Inc,SKU00001,Produit A,45,12,48
SUP002,Office Goods Ltd,SKU00015,Produit B,23,6,24
SUP003,Industrial Parts Co,SKU00042,Produit C,156,24,168
```

---

## 🔄 Flux de Données

### Pipeline d'Exécution Détaillé

```
┌──────────────────────────────────────────────────────────────────┐
│ ÉTAPE 1 : INITIALISER LE SCHÉMA PRESTO                          │
│ • CREATE SCHEMA IF NOT EXISTS hive.default                      │
│ • Vérification création schéma (opération idempotente)          │
│ • Garantit la possibilité de créer des tables au 1er lancement  │
└────────────────────┬─────────────────────────────────────────────┘
                     ▼
┌──────────────────────────────────────────────────────────────────┐
│ ÉTAPE 2 : VÉRIFIER LA DISPONIBILITÉ DES DONNÉES                 │
│ • Confirmer l'existence des fichiers HDFS pour la date          │
│ • Compter les fichiers commandes POS (attendre 5)               │
│ • Compter les fichiers stock entrepôts (attendre 3)             │
└────────────────────┬─────────────────────────────────────────────┘
                     ▼
┌──────────────────────────────────────────────────────────────────┐
│ ÉTAPE 3 : CRÉER LES TABLES HIVE                                 │
│ • CREATE EXTERNAL TABLE orders (location: HDFS /raw/orders/)    │
│ • CREATE EXTERNAL TABLE stock (location: HDFS /raw/stock/)      │
│ • Format: JSON                                                   │
└────────────────────┬─────────────────────────────────────────────┘
                     ▼
┌──────────────────────────────────────────────────────────────────┐
│ ÉTAPE 4 : VALIDER LA QUALITÉ DES DONNÉES                        │
│ • Contrôle: Tous les produits ont un fournisseur principal      │
│ • Contrôle: Pas de pics de demande >500% vs stock de sécurité   │
│ • Contrôle: Cohérence stock (pas de réservé si disponible = 0)  │
│ • Contrôle: Pas de doublons SKU par entrepôt                    │
└────────────────────┬─────────────────────────────────────────────┘
                     ▼
┌──────────────────────────────────────────────────────────────────┐
│ ÉTAPE 5 : CALCULER LA DEMANDE NETTE                             │
│ • Agréger les commandes par SKU (tous magasins)                 │
│ • Joindre avec niveaux stock par SKU (tous entrepôts)           │
│ • Formule: max(0, commandes + stock_sécurité - stock_libre)     │
│ • Exporter: aggregated_orders & net_demand vers HDFS            │
└────────────────────┬─────────────────────────────────────────────┘
                     ▼
┌──────────────────────────────────────────────────────────────────┐
│ ÉTAPE 6 : GÉNÉRER LES COMMANDES FOURNISSEURS                    │
│ • Joindre net_demand avec replenishment_rules                   │
│ • Arrondir aux colis: CEIL(demande / taille_colis) * taille     │
│ • Appliquer MOQ: max(qté_commande, qté_min_commande)            │
│ • Filtrer: order_quantity > 0                                    │
│ • Exporter: CSV vers /data/output/ et HDFS /output/             │
└────────────────────┬─────────────────────────────────────────────┘
                     ▼
┌──────────────────────────────────────────────────────────────────┐
│ ÉTAPE 7 : NETTOYER LES TABLES TEMPORAIRES                       │
│ • DROP TABLE IF EXISTS hive.default.orders                      │
│ • DROP TABLE IF EXISTS hive.default.stock                       │
│ • Logger les métriques d'exécution                              │
└──────────────────────────────────────────────────────────────────┘
```

### Formule de Calcul de la Demande Nette

```python
for each SKU:
    # Agrégation de la demande
    commandes_totales = SUM(quantité) FROM orders WHERE sku = ?
    
    # Agrégation du stock
    disponible_total = SUM(available_stock) FROM stock WHERE sku = ?
    réservé_total = SUM(reserved_stock) FROM stock WHERE sku = ?
    stock_libre = disponible_total - réservé_total
    
    # Récupération du stock de sécurité
    stock_sécurité = SELECT safety_stock FROM rules WHERE sku = ?
    
    # Calcul demande nette
    demande_nette = MAX(0, commandes_totales + stock_sécurité - stock_libre)
    
    # Arrondi aux colis
    taille_colis = SELECT case_size FROM rules WHERE sku = ?
    qté_commande = CEIL(demande_nette / taille_colis) * taille_colis
    
    # Application MOQ
    qté_min = SELECT min_order_quantity FROM rules WHERE sku = ?
    commande_finale = MAX(qté_commande, qté_min) IF demande_nette > 0
```

---

## 📊 Détails du Pipeline

### Configuration du DAG Airflow

**Planification :** `0 22 * * *` (Quotidien à 22h00 UTC)  
**Catchup :** `False` (pas de backfilling automatique)  
**Retries :** 2 tentatives par tâche  
**Délai entre Retries :** 5 minutes

**Dépendances des Tâches :**
```
initialize_presto_schema
         ↓
check_data_availability
         ↓
create_hive_tables
         ↓
validate_data_quality
         ↓
calculate_net_demand
         ↓
generate_supplier_orders
         ↓
cleanup_temp_tables
```

### Contrôles Qualité Données

| Contrôle | Description | Seuil |
|----------|-------------|-------|
| **Mapping Fournisseurs** | Tous les produits commandés doivent avoir un fournisseur principal | 0 non mappé |
| **Pic de Demande** | Les commandes ne doivent pas dépasser 5x le stock de sécurité | < 5% violations |
| **Cohérence Stock** | Pas de stock réservé quand disponible = 0 | 0 violation |
| **Doublons SKU** | Chaque SKU apparaît une seule fois par snapshot entrepôt | 0 doublon |

---

## 🖥️ Monitoring & Administration

### Interfaces Web

| Service | URL | Identifiants | Utilité |
|---------|-----|--------------|---------|
| **Airflow UI** | http://localhost:8081 | admin / admin | Monitoring DAG, logs, exécution tâches |
| **Presto UI** | http://localhost:8080 | - | Monitoring requêtes, statut cluster |
| **HDFS NameNode** | http://localhost:9870 | - | Explorateur HDFS, santé cluster |

### Connexions Bases de Données

```bash
# PostgreSQL (Données Maîtres)
docker exec -it procurement_postgres psql -U procurement -d procurement_db
# OU: localhost:5433 / procurement / procurement123

# PostgreSQL (Métadonnées Airflow)
docker exec -it airflow_postgres psql -U airflow -d airflow_db
# OU: localhost:5434 / airflow / airflow

# CLI Presto
docker exec -it presto presto-cli

# CLI HDFS
docker exec -it hadoop_client hdfs dfs -ls /procurement/
```

### Commandes Utiles

```bash
# Voir tous les conteneurs
docker-compose ps

# Logs Airflow en temps réel
docker-compose logs -f airflow_scheduler

# Vérifier l'utilisation HDFS
docker exec hadoop_client hdfs dfs -du -h /procurement/

# Exécuter une requête Presto
docker exec presto presto-cli --execute "SELECT COUNT(*) FROM hive.default.orders"

# Historique d'exécution DAG
docker exec airflow_webserver airflow dags list-runs -d procurement_pipeline

# Effacer l'historique DAG
docker exec airflow_webserver airflow dags delete procurement_pipeline

# Redémarrer un service
docker-compose restart presto

# Arrêt propre
docker-compose down

# Suppression complète (volumes inclus)
docker-compose down -v
```

---

## 🔍 Outils d'Analyse

### Script analyze_data.py

Outil de vue d'ensemble rapide et test système :

```bash
python scripts/analyze_data.py
```

**Sorties incluses :**

1. **Résumé Données Maîtres**
   - Nombre de produits, fournisseurs, entrepôts, règles
   
2. **Vue d'Ensemble HDFS**
   - Dernière date de données disponible
   - Nombre d'items commandés & produits uniques
   - Enregistrements stock & disponibilité

3. **Analyse Combinée**
   - Top 10 produits commandés (depuis HDFS)
   - Détails produits avec fournisseurs (depuis PostgreSQL)

### Requêtes SQL Analytiques

Exemples dans `sql/analytics_queries.sql` :

```sql
-- Top produits par volume de commande
SELECT sku, SUM(quantity) as total_qty
FROM hive.default.orders
GROUP BY sku
ORDER BY total_qty DESC
LIMIT 10;

-- Produits avec stock faible
SELECT s.sku, s.available_stock, r.safety_stock
FROM hive.default.stock s
JOIN postgresql.public.replenishment_rules r ON s.sku = r.sku
WHERE s.available_stock < r.safety_stock;

-- Résumé commandes par fournisseur
SELECT supplier_code, COUNT(*) as nb_produits, SUM(order_quantity) as qté_totale
FROM supplier_orders
GROUP BY supplier_code;

-- Détection anomalies stock
SELECT sku, warehouse_code, available_stock, reserved_stock
FROM hive.default.stock
WHERE reserved_stock > available_stock;
```

---

## 🔧 Résolution de Problèmes

### Problèmes Courants

#### 1. Services ne démarrent pas

**Symptôme :** Conteneur sort immédiatement ou affiche `unhealthy`

**Solution :**
```bash
# Vérifier les logs
docker-compose logs namenode
docker-compose logs presto

# Redémarrer service spécifique
docker-compose restart namenode

# Reset complet
docker-compose down -v
docker-compose up -d
```

#### 2. Erreur de connexion base de données

**Symptôme :** `psycopg2.OperationalError: could not connect`

**Solution :**
```bash
# Vérifier PostgreSQL actif
docker ps | grep postgres

# Tester connexion
docker exec procurement_postgres psql -U procurement -d procurement_db -c "SELECT 1"

# Vérifier disponibilité port 5433
netstat -an | grep 5433

# Sous Windows PowerShell
Get-NetTCPConnection -LocalPort 5433
```

#### 3. Échec upload HDFS

**Symptôme :** `hdfs: command not found` ou `No such file or directory`

**Solution :**
```bash
# Vérifier conteneurs Hadoop
docker ps | grep hadoop

# Vérifier accessibilité namenode
curl http://localhost:9870

# Vérifier safemode HDFS
docker exec namenode hdfs dfsadmin -safemode get

# Sortir du safemode si bloqué
docker exec namenode hdfs dfsadmin -safemode leave
```

#### 4. Timeout requête Presto

**Symptôme :** `Query exceeded maximum time limit`

**Solution :**
```bash
# Vérifier Presto actif
docker exec presto presto-cli --execute "SELECT 1"

# Vérifier connecteur Hive
docker exec presto cat /opt/presto-server/etc/catalog/hive.properties

# Redémarrer Presto
docker-compose restart presto

# Augmenter timeout (éditer docker/presto/config.properties)
# query.max-execution-time=30m
```

#### 5. DAG Airflow invisible

**Symptôme :** DAG n'apparaît pas dans l'UI

**Solution :**
```bash
# Vérifier syntaxe fichier DAG
python airflow/dags/procurement_pipeline_dag.py

# Rafraîchir DAGs
docker exec