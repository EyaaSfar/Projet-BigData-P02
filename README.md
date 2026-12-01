# Projet-BigData-P02 — Architecture Lambda sur PaySim

> **Détection de fraude bancaire** avec Hadoop MapReduce, Kafka Streaming, scikit-learn et FastAPI.

---

## 🏗️ Architecture

```
PaySim CSV
    │
    ├── [Batch Layer]  Hadoop HDFS + YARN
    │       MR1: Profils compte/heure
    │       MR2: Fenêtres glissantes 24h
    │
    ├── [Speed Layer]  Apache Kafka
    │       producer.py → replay chronologique
    │       consumer.py → détection temps réel
    │
    ├── [ML Layer]     scikit-learn
    │       Random Forest + Régression Logistique
    │
    └── [Serving Layer] FastAPI + SQLite
            GET /health, /stats, /alerts
            GET /accounts/{id}, /accounts/{id}/windows
```

---

## 📋 Prérequis

| Outil | Version | Usage |
|---|---|---|
| Python | ≥ 3.10 | Scripts, ML, API |
| Java JDK | 11 | Compilation MapReduce |
| Maven | ≥ 3.8 | Build des JARs Hadoop |
| Docker + Compose | ≥ 20.10 | Cluster Hadoop + Kafka |

---

## 🚀 Guide de Reproduction — Étape par Étape

### Étape 0 — Installation des dépendances Python

```bash
cd Projet-BigData-P02
pip install -r requirements.txt
```

---

### Étape 1 — Données PaySim

**Option A : Dataset réel Kaggle**
1. Télécharger depuis [Kaggle PaySim1](https://www.kaggle.com/datasets/ealaxi/paysim1)
2. Placer `PS_20174392719_1491204439457_log.csv` dans `data/raw/paysim_raw.csv`

**Option B : Données synthétiques (test local)**
```bash
python data/split_dataset.py --synthetic --n-synthetic 100000
```

**Découpage automatique :**
```bash
python data/split_dataset.py --raw data/raw/paysim_raw.csv
```

Vérifie `data/manifest.json` après exécution.

---

### Étape 2 — Lancement du Cluster (Docker)

```bash
docker-compose up -d

# Vérifier que tous les services sont UP
docker-compose ps
```

**Interfaces Web :**
| Service | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Kafka UI | http://localhost:8080 |
| API FastAPI | http://localhost:8000/docs |

---

### Étape 3 — MapReduce : Compilation et Exécution

#### Compilation

```bash
# MR1 — Profils compte/heure
cd mapreduce/mr1
mvn clean package -DskipTests
cd ../..

# MR2 — Fenêtres glissantes
cd mapreduce/mr2
mvn clean package -DskipTests
cd ../..
```

#### Upload des données dans HDFS

```bash
docker exec -it paysim-namenode bash

# Créer les répertoires HDFS
hdfs dfs -mkdir -p /paysim/input
hdfs dfs -mkdir -p /paysim/output

# Uploader les données
hdfs dfs -put /opt/paysim/data/processed/train_history.csv /paysim/input/

# Vérifier
hdfs dfs -ls /paysim/input/
```

#### Exécution MR1

```bash
docker exec -it paysim-namenode bash

yarn jar /opt/paysim/mapreduce/mr1/target/mr1-account-profiles.jar \
     com.bigdata.paysim.mr1.AccountProfileDriver \
     /paysim/input \
     /paysim/output/mr1_profiles

# Vérifier la sortie
hdfs dfs -ls /paysim/output/mr1_profiles/
hdfs dfs -cat /paysim/output/mr1_profiles/part-r-00000 | head -20
```

#### Exécution MR2

```bash
yarn jar /opt/paysim/mapreduce/mr2/target/mr2-sliding-windows.jar \
     com.bigdata.paysim.mr2.SlidingWindowDriver \
     /paysim/input \
     /paysim/output/mr2_windows

hdfs dfs -cat /paysim/output/mr2_windows/part-r-00000 | head -20
```

#### Récupération des sorties HDFS

```bash
# Sur le host (hors container)
docker exec paysim-namenode hdfs dfs -get /paysim/output/mr1_profiles /opt/paysim/data/mr1_output
docker exec paysim-namenode hdfs dfs -get /paysim/output/mr2_windows  /opt/paysim/data/mr2_output
```

---

### Étape 4 — Vue SQLite (Serving Layer)

```bash
python service/sqlite_view.py \
    --mr1 data/mr1_output \
    --mr2 data/mr2_output \
    --db  data/fraud_view.db
```

---

### Étape 5 — Machine Learning

```bash
# Entraînement (RF + LR avec cross-validation 5-fold)
python ml/train.py --train data/processed/train_history.csv --models ml/models

# Évaluation sur val_tuning.csv
python ml/evaluate.py --val data/processed/val_tuning.csv --report docs/ml_report.md
```

Rapport généré dans `docs/ml_report.md`.

---

### Étape 6 — Kafka Streaming

Dans deux terminaux séparés :

**Terminal 1 — Consumer** (démarrer en premier) :
```bash
python stream/consumer.py \
    --topic paysim-transactions \
    --bootstrap-servers localhost:9092 \
    --db data/fraud_view.db
```

**Terminal 2 — Producer** :
```bash
python stream/producer.py \
    --file data/processed/test_stream.csv \
    --topic paysim-transactions \
    --delay-ms 100
```

**Test sans Kafka** :
```bash
python stream/producer.py --dry-run --file data/processed/test_stream.csv | head -50
```

---

### Étape 7 — API FastAPI

```bash
uvicorn service.api:app --host 0.0.0.0 --port 8000 --reload
```

**Endpoints :**
```bash
curl http://localhost:8000/health
curl http://localhost:8000/stats
curl "http://localhost:8000/alerts?limit=10&min_conf=0.5"
curl http://localhost:8000/accounts/C123456
```

Documentation interactive : http://localhost:8000/docs

---

### Étape 8 — Tests Unitaires (T01–T10)

```bash
# Tous les tests
pytest tests/ -v

# Avec couverture
pytest tests/ -v --cov=. --cov-report=term-missing

# Un test spécifique
pytest tests/test_anti_leakage.py::TestT01NoLeakageSteps -v
```

---

## 📁 Structure du Projet

```
Projet-BigData-P02/
├── config/
│   ├── app.env
│   └── log4j.properties
├── data/
│   ├── raw/paysim_raw.csv
│   ├── processed/
│   │   ├── train_history.csv    (steps 1–400)
│   │   ├── val_tuning.csv       (steps 401–500)
│   │   ├── test_stream.csv      (steps 501+)
│   │   ├── sample_micro.csv     (1000 lignes équilibrées)
│   │   └── rejected_records.csv
│   ├── manifest.json
│   └── split_dataset.py
├── mapreduce/
│   ├── mr1/  (Java Maven — Profils compte/heure)
│   └── mr2/  (Java Maven — Fenêtres glissantes 24h)
├── stream/
│   ├── producer.py
│   └── consumer.py
├── ml/
│   ├── train.py
│   ├── evaluate.py
│   └── models/
├── service/
│   ├── sqlite_view.py
│   └── api.py
├── tests/
│   └── test_anti_leakage.py   (T01–T10)
├── docs/
│   └── ml_report.md           (généré)
├── docker-compose.yml
├── requirements.txt
└── README.md
```

---

## 🔬 Tests — T01 à T10

| Test | Description | Cible |
|---|---|---|
| T01 | Pas de chevauchement train/val/test | Anti-leakage temporel |
| T02 | Checksums SHA256 du manifest | Intégrité données |
| T03 | Colonnes attendues dans chaque split | Format CSV |
| T04 | Records rejetés bien motivés | Qualité rejet |
| T05 | Format TSV MR1 parseable | Hadoop output |
| T06 | Fenêtres MR2 cohérentes | Sliding window |
| T07 | JSON producer correct | Kafka sérialisation |
| T08 | Consumer détecte fraudes évidentes | Règles heuristiques |
| T09 | API /health retourne 200 | FastAPI health |
| T10 | Features ML sans leakage cible | Anti-leakage ML |

---

## 🧑‍💻 Auteurs

Projet académique Big Data — Architecture Lambda sur PaySim Financial Dataset.

---

## 📄 Licence

Usage académique uniquement. Dataset PaySim : © Edgar Alonso Lopez-Rojas.
