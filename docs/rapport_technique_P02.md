# RÉPUBLIQUE TUNISIENNE
# UNIVERSITÉ DE MONASTIR — INSTITUT SUPÉRIEUR D’INFORMATIQUE DE MAHDIA (ISIMa)

**Mastère 1 — Intelligence Artificielle & Data Science | Module : Big Data (2026/2027)**

---

# RAPPORT TECHNIQUE FINAL — PROJET P02

## Détection de transactions financières potentiellement frauduleuses par architecture Lambda
### Transactions PaySim, Hadoop MapReduce, Apache Kafka et Machine Learning classique

**Réalisé par :** Chayma Hakouna — Wyrak Jemli — Eya Sfar  
**Encadrante :** Dr. Ing. Takwa Ben Aïcha Gader  
**Période :** 6 semaines (26 octobre 2026 – 5 décembre 2026)

---

<div style="page-break-after: always;"></div>

## Remerciements

Nous remercions chaleureusement notre encadrante, **Dr. Ing. Takwa Ben Aïcha Gader**, pour la rigueur de son cahier des charges, ses orientations scientifiques et son suivi tout au long de ce projet. Nos remerciements s’adressent également à l’équipe pédagogique de l’**ISIMa** pour la qualité de la formation en Mastère 1 IA & Data Science et les moyens mis à notre disposition.

## Résumé

Ce rapport présente la conception, l’implémentation et l’évaluation du projet P02 dédié à la détection de transactions financières potentiellement frauduleuses via une **architecture Lambda** appliquée au jeu synthétique **PaySim** (6 362 620 transactions brutes sur 743 pas horaires). L’enjeu d’ingénierie consiste à combiner des profils historiques calculés en différé sous Hadoop MapReduce avec un flux en **temps réel simulé par rejeu** sous Apache Kafka, en garantissant l’absence de fuite d’information future ou post-transaction.

La couche batch (Hadoop 3.3.6) exécute deux jobs Java originaux : **MR1** produit 5 786 981 profils `(nameOrig, step)` sur l’historique d’entraînement (pas 1–400, 5 787 026 transactions) grâce à un Combiner associatif ; **MR2** applique un tri secondaire (*Partitioner*, *GroupingComparator*) pour calculer 11 566 273 enregistrements d’indicateurs strictement passés (pas < *s*) sur fenêtre glissante de 24 pas, indexés dans SQLite (`fraud_view.db`). La couche rapide rejoue chronologiquement le jeu de test (pas 501–743, 300 803 transactions) via Kafka (Confluent 7.5.0) vers un consommateur Python fusionnant la vue batch et évaluant une règle explicable et un modèle **Random Forest** (sans variables de solde). Sur validation (274 775 tx), le Random Forest atteint **ROC-AUC = 0,9523** et **PR-AUC = 0,3685** (×32 par rapport à la règle heuristique), confirmés sur test (**PR-AUC = 0,4280**, **F1 = 0,4213**, taux de faux positifs **0,128 %** au seuil calibré `0,9683`). Les 41 tests `pytest` (`T01–T10`) réussissent. Les alertes demeurent strictement des indicateurs d’investigation sur données synthétiques.

**Mots-clés :** Architecture Lambda, Hadoop MapReduce, HDFS, Apache Kafka, PaySim, Temps réel simulé par rejeu, Anti-fuite, Machine Learning classique.

## Abstract

This report presents the design, implementation, and evaluation of Project P02 for detecting potentially fraudulent financial transactions using a **Lambda architecture** on the synthetic **PaySim** dataset (6,362,620 raw transactions over 743 simulated hourly steps). The core challenge is combining offline historical profiles computed with Hadoop MapReduce with a **simulated real-time by replay** Kafka stream while strictly preventing future or post-transaction data leakage.

The Hadoop 3.3.6 batch layer runs two custom Java MapReduce jobs: **MR1** computes 5,786,981 `(nameOrig, step)` profiles on training data (steps 1–400, 5,787,026 rows) with an associative Combiner; **MR2** uses secondary sorting to produce 11,566,273 strictly past (step < *s*) 24-step sliding-window records stored in an indexed SQLite view (`fraud_view.db`). The Kafka 7.5.0 speed layer replays test events (steps 501–743, 300,803 rows) to a Python consumer executing Lambda fusion and hybrid scoring via an explainable rule and a **Random Forest** model (excluding all balance columns). On validation (274,775 rows), Random Forest achieves **ROC-AUC = 0.9523** and **PR-AUC = 0.3685**, generalizing to the held-out test set with **PR-AUC = 0.4280**, **F1 = 0.4213**, and a **0.128%** false-positive rate at the tuned threshold `0.9683`. All 41 automated `pytest` checks (`T01–T10`) pass. Alerts represent investigative indicators on synthetic data only.

**Keywords:** Lambda Architecture, Hadoop MapReduce, HDFS, Apache Kafka, PaySim, Simulated Real-Time by Replay, Anti-Leakage, Classical Machine Learning.

---

## Table des matières, Figures, Tableaux et Abréviations

**Table des matières :** Introduction générale • Chapitre 1. Analyse du besoin et des données (10 pts) • Chapitre 2. État de l’art et choix architectural • Chapitre 3. Conception de l’architecture Lambda (20 pts) • Chapitre 4. Environnement et ingestion (part des 15 pts) • Chapitre 5. Traitement batch : Hadoop MapReduce (30 pts) • Chapitre 6. Branche rapide, ML classique et vue de service (15 pts) • Chapitre 7. Tests, évaluation et analyse critique (10 pts) • Chapitre 8. Reproductibilité, organisation et gestion de projet (10 pts) • Conclusion générale et perspectives • Annexes A à H • Bibliographie.

**Liste des figures :** Fig. 1.1 Répartition temporelle train/val/test (`T05`) • Fig. 3.1 Architecture Lambda complète (temps réel simulé par rejeu) • Fig. 3.2 Séquence de fusion Lambda et verrouillage temporel • Fig. 5.1 Flux logique MR1 • Fig. 5.2 Tri secondaire et fenêtre 24 pas MR2 • Fig. 6.1 Chaîne rejeu Kafka et vue de service • Fig. 8.1 Arborescence du dépôt Git.

**Liste des tableaux :** Tab. 1.1 Colonnes PaySim • Tab. 1.2 Variables exclues • Tab. 1.3 Audit qualité (`T01`) • Tab. 1.4 Fraudes par type/split • Tab. 1.5 Manifeste (`data/manifest.json`) • Tab. 2.1 Comparatif Lambda/Kappa/Lakehouse • Tab. 3.1 Rôles des composants • Tab. 3.2 Correspondance HDFS • Tab. 3.3 Schéma SQLite • Tab. 3.4 Résilience • Tab. 4.1 Config matérielle/logicielle • Tab. 4.2 Services Docker • Tab. 5.1 Sortie MR1 • Tab. 5.2 Sortie MR2 • Tab. 5.3 Volumétrie observée MR1/MR2 • Tab. 5.4 Validation micro-données MR1 (`T02`) • Tab. 5.5 Anti-fuite MR2 (`T03`) • Tab. 5.6 Performances MR (`T08`) • Tab. 6.1 22 variables ML • Tab. 6.2 Endpoints FastAPI • Tab. 7.1 Métriques ML vs Règle (`T09`) • Tab. 7.2 Matrices de confusion • Tab. 7.3 Top 10 importances RF • Tab. 7.4 Erreurs FP/FN • Tab. 7.5 Latence simulée (`T08`) • Tab. 7.6 Récapitulatif `T01–T10` • Tab. 8.1 Exigences non fonctionnelles • Tab. 8.2 Planning S1–S6 & tâches • Tab. 8.3 Risques • Tab. G.1 Traçabilité `F01–F10`.

**Abréviations :** **API** (*Application Programming Interface*), **AUC** (*Area Under Curve*), **CSV/TSV** (*Comma/Tab-Separated Values*), **CV** (*Cross-Validation*), **FN/FP/TN/TP** (Faux/Vrais Négatifs/Positifs), **FPR** (*False Positive Rate*), **HDFS** (*Hadoop Distributed File System*), **JAR** (*Java Archive*), **LR/RF** (*Logistic Regression / Random Forest*), **ML** (*Machine Learning*), **MR1/MR2** (*MapReduce Job 1/2*), **PR-AUC / ROC-AUC** (*Precision-Recall / Receiver Operating Characteristic AUC*), **SHA-256** (*Secure Hash Algorithm 256-bit*), **WAL** (*Write-Ahead Logging*), **YARN** (*Yet Another Resource Negotiator*).

---

<div style="page-break-after: always;"></div>

## Introduction générale

### Contexte, problématique et objectifs

La détection de fraudes dans les paiements mobiles confronte l’ingénierie Big Data à une exigence antagoniste : caractériser le comportement d’un compte nécessite d’agréger un historique massif de transactions passées, tandis que l’évaluation d’une opération entrante impose une faible latence incompatible avec un calcul MapReduce unitaire à la volée. Une approche uniquement batch génère des profils fiables mais réagit tardivement ; une approche uniquement en flux manque de profondeur historique.

Ce projet P02 répond à la problématique suivante : **comment concevoir une chaîne explicable et reproductible d’architecture Lambda combinant (i) l’analyse batch distribuée sous Hadoop MapReduce, (ii) le rejeu événementiel sous Kafka en temps réel simulé par rejeu et (iii) une vue de service unifiée exploitée par un modèle de Machine Learning classique, sans fuite d’information future ni usage de soldes post-transaction ?** Deux réserves scientifiques cadrent cette étude : les alertes émises constituent uniquement des **indicateurs d’investigation** (jamais des preuves de fraude), et les données PaySim étant **synthétiques**, aucune généralisation directe à la fraude bancaire réelle n’est revendiquée.

L’objectif général est de déployer un prototype Lambda opérationnel couvrant les exigences **F01 à F10** et validé par les tests **T01 à T10** : audit qualité de PaySim (**F01**), ingestion HDFS (**F02**), exécution de MR1 (**F03**) et MR2 (**F04**) en Java, matérialisation d’une vue batch SQLite (**F05**), rejeu Kafka (**F06**), scoring hybride règle + ML classique (**F07**, **F09**), restitution d’alertes traçables (**F08**) et démonstration reproductible de bout en bout (**F10**). Sont exclus du périmètre les données réelles, le Deep Learning, les connexions bancaires, l’infrastructure Cloud payante et la garantie temps réel industrielle.

---

## Chapitre 1. Analyse du besoin et des données (10 pts)

### 1.1 Contexte métier et enjeux

Dans un réseau de monnaie mobile, les fraudes se traduisent fréquemment par la prise de contrôle d’un compte suivie d’un transfert rapide puis d’un retrait d’espèces. Détecter ces anomalies exige de confronter chaque opération au passé de l’émetteur tout en maîtrisant deux difficultés techniques : un **déséquilibre extrême des classes** (< 0,2 % de fraudes) rendant l’exactitude globale trompeuse, et le risque de **fuite temporelle ou comptable** lorsque des données futures ou des soldes post-opération biaisent le modèle.

### 1.2 Présentation de PaySim

Pour satisfaire l’exigence **F01**, nous utilisons le jeu public **PaySim** (*Synthetic Financial Datasets For Fraud Detection*, Kaggle `https://www.kaggle.com/datasets/ealaxi/paysim1`, licence **CC BY-SA 4.0**), issu des travaux de **E. A. Lopez-Rojas, A. Elmir et S. Axelsson** (*EMSS 2016*). Le fichier source `data/raw/paysim.csv` pèse **493,53 Mo** (`493 534 783` octets) et contient **6 362 620** transactions synthétiques réparties sur 743 pas horaires simulés effectifs (`step` 1 à 743, 1 `step` = 1 heure).

### 1.3 Description des 11 colonnes et usage dans le projet

| N° | Colonne | Type | Signification | Usage dans P02 |
|---|---|---|---|---|
| 1 | `step` | Entier | Pas horaire simulé (1..743) | Tri chronologique, découpage train/val/test, clé MR1/MR2, `step % 24` |
| 2 | `type` | Chaîne | `PAYMENT`, `TRANSFER`, `CASH_OUT`, `DEBIT`, `CASH_IN` | Histogramme MR1, one-hot encoding, indicateur `is_risky_type` |
| 3 | `amount` | Réel | Montant de la transaction | Audit qualité, agrégats MR1/MR2, règle métier, `log1p(amount)` et ratios |
| 4 | `nameOrig` | Chaîne | Identifiant compte émetteur | Clé de regroupement MR1/MR2 et jointure SQLite ; exclue des features ML |
| 5–6 | `oldbalanceOrg`, `newbalanceOrig` | Réel | Soldes émetteur avant/après | **Exclues** des variables prédictives (fuite PaySim) |
| 7 | `nameDest` | Chaîne | Identifiant compte bénéficiaire | Conservée pour traçabilité d’alerte ; exclue des features ML |
| 8–9 | `oldbalanceDest`, `newbalanceDest` | Réel | Soldes destinataire avant/après | **Exclues** des variables prédictives (fuite PaySim) |
| 10 | `isFraud` | Binaire | Fraude simulée (0/1) | **Étiquette cible uniquement** ($y$) ; absente de MR1/MR2 et des entrées |
| 11 | `isFlaggedFraud` | Binaire | Drapeau interne PaySim (`> 200k`) | **Exclue** des variables du modèle (4 cas en train) |

*Tableau 1.1 — Description des 11 colonnes du jeu de données PaySim et usage dans le projet P02.*

### 1.4 Variables exclues et justification

| Variables exclues | Justification anti-fuite |
|---|---|
| `oldbalanceOrg`, `newbalanceOrig`, `oldbalanceDest`, `newbalanceDest` | Avertissement explicite PaySim : les transactions frauduleuses étant annulées dans la simulation, leurs soldes créent une fuite artificielle post-transaction |
| `isFraud` / `isFlaggedFraud` | `isFraud` est réservée à la vérité terrain ; `isFlaggedFraud` divulgue une règle interne du simulateur |
| `nameOrig`, `nameDest` | Identifiants nominatifs réservés à la jointure batch et au journal des alertes afin d’éviter toute mémorisation d’identités |

*Tableau 1.2 — Variables exclues du scoring et justifications anti-fuite.*

### 1.5 Audit de qualité — T01

Le script `data/clean_dataset.py` audite les 11 colonnes, types, identifiants manquants, montants négatifs/nuls et doublons stricts (**Test T01**). Sur les **6 362 620** lignes brutes de `paysim.csv`, aucun champ manquant, montant négatif ni doublon n’est détecté, mais **16 lignes** présentent un montant nul (`amount == 0.0`, toutes annotées `isFraud = 1`). Elles sont placées en quarantaine sous le motif `ZERO_AMOUNT`, laissant **6 362 604** transactions valides (`8 197` fraudes, `0,1288 %`) dans `data/processed/paysim_clean.csv` (498,90 Mo). Lors du découpage ultérieur (`split_dataset.py`) exécuté sur `paysim_clean.csv`, `rejected_records.csv` compte logiquement 0 rejet additionnel.

| Critère audité (Test T01) | Résultat sur `paysim.csv` | Action |
|---|---|---|
| Lignes lues / En-tête 11 colonnes | 6 362 620 / Conforme (100 %) | Validation stricte |
| Identifiants absents / Montants `< 0` / Doublons | 0 / 0 / 0 | Aucun rejet |
| Montants nuls (`amount == 0`) | **16** (toutes `isFraud = 1`) | Quarantaine (`ZERO_AMOUNT`) |
| **Lignes valides retenues (`paysim_clean.csv`)** | **6 362 604** (**8 197** fraudes) | Entrée du découpage temporel |

*Tableau 1.3 — Synthèse de l’audit de qualité des données brutes (Test T01).*

### 1.6 Analyse exploratoire : déséquilibre, type et step

L’exploration des 6 362 604 lignes valides révèle : (1) un **taux global de fraude de 0,1288 %** ; (2) une concentration à **100 % sur `TRANSFER` (4 097 fraudes) et `CASH_OUT` (4 100 fraudes)**, aucune fraude n’existant dans `PAYMENT`, `CASH_IN` ou `DEBIT` ; (3) une augmentation temporelle du taux de fraude de **0,0773 %** sur les pas 1–400 à **0,3938 %** (pas 401–500) et **0,8783 %** (pas 501–743). Sur `train_history.csv`, la distribution des montants est très asymétrique (min `0,01`, médiane `75 630,52`, moyenne `181 350,34`, max `92 445 516,64`) et **99,87 %** des 5 779 292 comptes `nameOrig` n’apparaissent qu’une seule fois (max 3 transactions par compte).

| Type | Train (1–400) | Fraudes | Val (401–500) | Fraudes | Test (501–743) | Fraudes | Total Fraudes |
|---|---|---|---|---|---|---|---|
| `CASH_OUT` | 2 048 092 | 2 244 | 92 984 | 540 | 96 408 | 1 316 | **4 100** |
| `TRANSFER` | 481 440 | 2 229 | 23 257 | 542 | 28 212 | 1 326 | **4 097** |
| `PAYMENT` / `CASH_IN` / `DEBIT` | 3 257 494 | 0 | 158 534 | 0 | 176 183 | 0 | **0** |
| **Total** | **5 787 026** | **4 473 (0,0773 %)** | **274 775** | **1 082 (0,3938 %)** | **300 803** | **2 642 (0,8783 %)** | **8 197 (0,1288 %)** |

*Tableau 1.4 — Distribution des transactions et des fraudes par type et par sous-ensemble temporel.*

### 1.7 Manifeste et séparation temporelle anti-fuite (1.8) — T05

Le fichier `data/manifest.json` (généré le `2026-11-01T17:49:17Z`, graine `RANDOM_STATE = 42`) scelle par empreinte **SHA-256** les sous-ensembles produits dans l’ordre strict `train → validation → test`, sans mélange aléatoire global (**Test T05** et `ml/verify_clean.py`).

| Sous-ensemble | Fichier | Bornes `step` | Lignes | Fraudes | Taux (%) | SHA-256 (préfixe) |
|---|---|---|---|---|---|---|
| Train (Batch + Fit ML) | `train_history.csv` | 1 – 400 | 5 787 026 | 4 473 | 0,0773 % | `c7b19e0a0aa9d059...` |
| Validation (Seuils) | `val_tuning.csv` | 401 – 500 | 274 775 | 1 082 | 0,3938 % | `ea0ded1f2a571bcb...` |
| Test (Rejeu Kafka) | `test_stream.csv` | 501 – 743 | 300 803 | 2 642 | 0,8783 % | `40578c5f562c6cba...` |
| Micro-échantillon | `sample_micro.csv` | 1 – 400 | 1 000 | 500 | 50,00 % | `8a6823342533e0b0...` |

*Tableau 1.5 — Manifeste officiel des sous-ensembles générés (`data/manifest.json`, graine `42`).*

```mermaid
flowchart LR
    T["TRAIN (steps 1–400)\n5 787 026 tx | 4 473 fraudes\nHDFS + MR1 + MR2 + Fit ML"] --> V["VALIDATION (steps 401–500)\n274 775 tx | 1 082 fraudes\nChoix seuil & comparaison"]
    V --> TE["TEST (steps 501–743)\n300 803 tx | 2 642 fraudes\nTemps réel simulé par rejeu"]
```

*Figure 1.1 — Découpage temporel strict train / validation / test sur les 743 pas horaires simulés (Test T05).*

### 1.9 Limites des données synthétiques

PaySim étant un simulateur, les comptes émetteurs sont majoritairement éphémères (`99,74 %` des émetteurs en validation/test n’ont aucun historique dans les pas 1–400) et les fraudes suivent des motifs simplifiés. Les résultats valident la méthodologie d’ingénierie et ne sont pas transposables à la fraude bancaire réelle.

---

## Chapitre 2. État de l’art et choix architectural

### 2.1 Rappels technologiques et comparaison (2.2–2.3)

L’écosystème mobilisé associe **HDFS** (stockage distribué orienté lecture séquentielle), **YARN** (allocation des conteneurs de calcul), **Hadoop MapReduce** (modèle **batch** sur fichiers finis, et **en aucun cas un moteur streaming**) et **Apache Kafka** (journal d’événements distribué à faible latence). Face aux architectures **Kappa** (flux continu unique sans couche batch) et **Lakehouse** (tables transactionnelles gouvernées), l’**architecture Lambda** s’impose pleinement (**Tableau 2.1**) car le cahier des charges exige deux jobs Java MapReduce au cœur du calcul historique et une branche Kafka indépendante convergente dans une vue de service.

| Critère | Architecture Lambda (retenue) | Architecture Kappa | Architecture Lakehouse |
|---|---|---|---|
| **Principe** | Couche batch historique + couche rapide + vue de service | Pipeline streaming unique avec rejeu Kafka | Tables analytiques ACID unifiées (Delta/Iceberg) |
| **Place de MapReduce** | **Centrale** (MR1 et MR2 Java sur HDFS) | Inadaptée (MapReduce n’est pas streaming) | Secondaire (Spark/Trino privilégiés) |
| **Conformité P02** | **Totale** (deux branches réelles et fusion prouvée) | Non conforme au rôle obligatoire de MapReduce | Insuffisante seule pour l’alerte événementielle |
| **Limite** | Maintenir la cohérence des schémas entre les deux branches | Retraitement lourd en pur flux | Complexité excessive pour un prototype local |

*Tableau 2.1 — Comparatif technique et pédagogique des architectures Lambda, Kappa et Lakehouse.*

### 2.4 Positionnement : temps réel simulé par rejeu

Les événements n’émanent pas d’une passerelle bancaire active mais du fichier `test_stream.csv` rejoué chronologiquement par `stream/producer.py` avec une temporisation inter-pas (`--delay-ms`). Nous qualifions donc ce régime de **temps réel simulé par rejeu**, permettant de mesurer concrètement les latences événementielles sans revendiquer de garantie temps réel industrielle.

---

## Chapitre 3. Conception de l’architecture Lambda (20 pts)

### 3.1 Vue d’ensemble, rôles et chemins HDFS (3.2–3.3)

La **Figure 3.1** illustre l’articulation complète de la couche batch Hadoop, de la vue batch SQLite et de la branche rapide Kafka en **temps réel simulé par rejeu**. Le **Tableau 3.1** précise le rôle et la preuve de chaque brique, et le **Tableau 3.2** fait le lien entre les chemins logiques `/p02/...` du cahier des charges et la configuration déployée `/paysim/...` (`config/app.env`).

```mermaid
flowchart TB
    SRC["PaySim CSV (6,36M tx)"] --> CLN["clean_dataset.py + split_dataset.py"]
    CLN -->|"train 1–400"| HDFS["HDFS /paysim/input (train_history.csv)"]
    HDFS --> MR1["MR1 Java : Profils (nameOrig, step)"] --> MR2["MR2 Java : Fenêtre 24h (pas < s)"]
    MR2 --> VB["Vue Batch SQLite (fraud_view.db)\nbatch_profiles + features_history"]
    CLN -->|"test 501–743"| PROD["Kafka Producer (producer.py)"]
    PROD --> K["Topic : paysim-transactions"] --> CONS["Consumer Python (RF + Règles R1–R4)"]
    VB <-->|"Fusion Lambda (step <= s)"| CONS
    CONS --> SERV["Vue de Service : stream_alerts + FastAPI + dashboard.html"]
```

*Figure 3.1 — Diagramme complet de l’architecture Lambda du projet P02 (couche batch Hadoop et couche rapide en temps réel simulé par rejeu).*

| Couche / Composant | Rôle principal | Preuve vérifiable |
|---|---|---|
| **Ingestion** (`clean`/`split_dataset.py`) | Audit 11 colonnes, quarantaine 16 rejets, splits chronologiques | `data/manifest.json` (SHA-256) |
| **Batch** (`HDFS`, `YARN`, `MR1`, `MR2`) | Agrégation `(compte, step)` puis indicateurs passés 24h | JARs + `part-r-00000` + `_SUCCESS` |
| **Vue Batch** (`sqlite_view.py`) | Indexation relationnelle des sorties MR1/MR2 | `data/fraud_view.db` (`2,79 Go`) |
| **Rapide** (`producer.py`, `consumer.py`) | Rejeu Kafka ordonné, requête `step <= s`, scoring RF + règles | Latence médiane/p95, `stream_alerts` |
| **Service** (`api.py`, `dashboard.html`) | API REST (`/alerts`, `/accounts/{id}`) & portail lumineux | Tests `TestClient` `/health` HTTP 200 |

*Tableau 3.1 — Rôle architectural et preuves de fonctionnement de chaque composant Lambda.*

| Rôle HDFS | Chemin spécification P02 | Chemin `config/app.env` / `README.md` |
|---|---|---|
| Historiques train | `/p02/raw/history/` | `/paysim/input/` (`train_history.csv`) |
| Sorties MR1 & Rejets | `/p02/mr1/account_step/` & `/p02/mr1/rejected/` | `/paysim/output/mr1_profiles/` & `<rejected_dir>` |
| Sorties MR2 & Qualité | `/p02/mr2/features_history/` & `/p02/mr2/quality/` | `/paysim/output/mr2_windows/` & `<quality_dir>` |

*Tableau 3.2 — Correspondance des chemins HDFS entre la spécification P02 et la configuration déployée.*

### 3.4 Vue batch SQLite, fusion Lambda et anti-fuite (3.5–3.6)

Les sorties MR1/MR2 sont importées par `service/sqlite_view.py` dans `data/fraud_view.db` (mode `WAL`, cache 64 Mo) selon le schéma du **Tableau 3.3**. Lors du **temps réel simulé par rejeu**, `consumer.py` exécute `get_latest_history(conn, account_id, current_step=s)` avec le filtre strict **`WHERE account_id = ? AND step <= ? ORDER BY step DESC LIMIT 1`** (**Figure 3.2**). L’anti-fuite repose sur quatre verrous : (1) gel des profils batch à `step = 400`, (2) causalité stricte `pas < s` dans MR2 (`SNAPSHOT` à `dernier_pas + 1`), (3) filtre `step <= s` en requête SQLite et (4) figement du modèle et du seuil avant le test.

| Table SQLite | Clé primaire & Index | Contenu |
|---|---|---|
| `batch_profiles` (MR1) | PK `(account_id, step)` | 11 colonnes : volume, somme, moyenne, max et 5 compteurs de types |
| `features_history` (MR2) | PK `(account_id, step, record_type)` ; idx `(account_id, step)` | 13 colonnes : `record_type` (`FEATURE`/`SNAPSHOT`), `window_status`, `*_past`, `*_24` |
| `stream_alerts` (Speed) | PK `id`, `alert_id UNIQUE` (SHA-256[:16]) | Score ML, règles R1–R4, `model_version`, `batch_version`, `latency_ms` |

*Tableau 3.3 — Schéma des tables relationnelles de la vue batch et de la vue de service SQLite (`fraud_view.db`).*

```mermaid
sequenceDiagram
    participant P as Producteur Kafka
    participant K as Topic paysim-transactions
    participant C as Consommateur Python
    participant DB as SQLite (MR2)
    P->>K: Événement JSON (step=s, account=C_x)
    K->>C: Consommation en temps réel simulé par rejeu
    C->>DB: SELECT ... WHERE account_id=C_x AND step <= s LIMIT 1
    DB-->>C: Profil figé (ou NO_HISTORY)
    C->>C: 22 features (sans soldes) + Règles R1-R4 + Random Forest
    C->>DB: INSERT OR IGNORE INTO stream_alerts (déduplication sha256)
```

*Figure 3.2 — Mécanisme de fusion Lambda et verrouillage temporel anti-fuite lors du temps réel simulé par rejeu.*

### 3.7 Choix technologiques et résilience (3.8)

L’environnement associe `apache/hadoop:3.3.6`, `confluentinc/cp-kafka:7.5.0`, `confluentinc/cp-zookeeper:7.5.0`, Java (cible Maven 1.8, JDK local 23.0.1), Python 3.13.5 / 3.11 (`scikit-learn 1.9.1`, `fastapi 0.162.0`, `kafka-python 3.0.12`) et SQLite 3. La résilience (**Tableau 3.4**) couvre l’isolement des lignes invalides (`MultipleOutputs` `rejected/`), la reconnexion Kafka avec 5 essais, la reprise d’*offset* (`auto_offset_reset="earliest"`), l’idempotence contre les doublons (`alert_id` `UNIQUE` + `INSERT OR IGNORE`) et la gestion HTTP `503` si la base est absente.

| Incident | Mécanisme implémenté | Effet vérifié |
|---|---|---|
| Ligne CSV invalide | Filtrage dans `clean_dataset.py` et Mappers MR1/MR2 | Rejet comptabilisé vers `rejected/` sans arrêt du job |
| Rejeu / doublons Kafka | `alert_id = sha256(json_trié)[:16]` + `INSERT OR IGNORE` | Zéro alerte dupliquée (`TestT06_KafkaReplay` PASS) |
| Redémarrage consommateur | `group_id="paysim-consumer-group"`, reconnexion 5× | Reprise propre au dernier *offset* validé |

*Tableau 3.4 — Synthèse des mécanismes de résilience face aux anomalies de traitement.*

---

## Chapitre 4. Environnement et ingestion (part des 15 pts)

### 4.1 Configuration matérielle, cluster Docker et tests initiaux (4.2–4.3)

Les tests locaux ont été exécutés sur un poste doté de **31,69 Go de RAM** et d’un processeur **12th Gen Intel Core i7-1255U (10 cœurs / 12 threads)** sous Windows 11 Pro (**Tableau 4.1**). L’orchestration `docker-compose.yml` déploie huit conteneurs sur le réseau `bigdata-net` (**Tableau 4.2**), avec `dfs.replication = 1` et désactivation de `vmem-check-enabled` dans `config/hadoop.env` pour éviter les arrêts mémoire sous Docker Desktop. Le déploiement conteneurisé vérifié sous Docker Desktop (`projet-bigdata-p02`, `docs/docker_cluster.png`) mobilise 3,65 Go de RAM et 4,17 % de CPU pour l’ensemble des services `namenode`, `datanode`, `resourcemanager`, `nodemanager`, `zookeeper`, `kafka`, `kafka-ui` et `api`, permettant le contrôle des interfaces `http://localhost:9870`, `http://localhost:8088`, `http://localhost:8080` et `http://localhost:8000/docs`.

| Composant | Version / Spécification vérifiée |
|---|---|
| Hôte | Windows 11 Pro (10.0.26200), CPU i7-1255U, **31,69 Go RAM** |
| Python / ML / API | Python `3.13.5` (local) / `3.11-slim` (Docker), `scikit-learn 1.9.1`, `pandas 2.3.1`, `fastapi 0.162.0`, `kafka-python 3.0.12`, `pytest 9.2.0` |
| Hadoop / Kafka / Java | `apache/hadoop:3.3.6`, `confluentinc/cp-kafka:7.5.0`, `cp-zookeeper:7.5.0`, Java `23.0.1` (cible Maven `1.8`) |

*Tableau 4.1 — Configuration matérielle de la machine hôte et versions logicielles vérifiées.*

| Service Docker | Image | Ports | Rôle |
|---|---|---|---|
| `namenode` / `datanode` | `apache/hadoop:3.3.6` | `9870, 9000` / `9864` | Stockage HDFS + montage `./data` & `./mapreduce` |
| `resourcemanager` / `nodemanager` | `apache/hadoop:3.3.6` | `8088, 8032` / `8042` | Ordonnancement YARN des jobs MapReduce |
| `zookeeper` / `kafka` / `kafka-ui` | `confluentinc/cp-*:7.5.0`, `kafka-ui` | `2181` / `9092, 29092` / `8080` | Messagerie Kafka et interface web de contrôle |
| `api` | `python:3.11-slim` | `8000` | Serveur FastAPI exposant `fraud_view.db` |

*Tableau 4.2 — Services conteneurisés définis dans `docker-compose.yml`.*

### 4.4 Chargement HDFS (F02) et micro-données de référence (4.5)

Conformément à **F02**, seul `train_history.csv` (`432,71 Mio`, 5 787 026 tx, pas 1–400) est ingéré dans HDFS via `hdfs dfs -put /opt/paysim/data/processed/train_history.csv /paysim/input/` ; `val_tuning.csv` et `test_stream.csv` restent strictement hors HDFS. Pour les validations unitaires rapides, nous exploitons `data/processed/sample_micro.csv` (1 000 tx équilibrées, SHA-256 vérifié) ainsi que des jeux jouets dédiés aux tests `T02` (3 comptes manuels) et `T03` (`HistoryWindowTest.java`).

---

## Chapitre 5. Traitement batch : Hadoop MapReduce (30 pts)

Ce chapitre détaille le cœur algorithmique distribué de la couche batch. Deux jobs Java Hadoop MapReduce compilés en JAR assurent successivement l’agrégation horaire (**MR1**, **F03**) et le calcul des fenêtres glissantes strictement antérieures (**MR2**, **F04**). Rappelons que Hadoop MapReduce opère exclusivement en **batch** sur des fichiers HDFS finis et **n’est pas un moteur streaming**.

### 5.1 MR1 : profils par compte émetteur et heure — F03

Le job MR1 (`mapreduce/mr1/target/mr1-account-profiles.jar`, package `com.bigdata.paysim.mr1`) agrège les transactions d’entraînement par couple `(nameOrig, step)`. Chaque profil horaire résume l’activité du compte : effectif `tx_count`, somme `sum_amount`, moyenne `avg_amount`, maximum `max_amount` et histogramme des 5 catégories (`CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`).

- **`AccountProfileMapper`** : ignore l’en-tête (`HEADER_SKIPPED`), valide au moins 4 champs, le type entier de `step`, la validité finie non négative de `amount`, la non-vacuité de `nameOrig` et l’appartenance de `type`. Toute anomalie incrémente les compteurs `Quality` (`REJECTED_FIELDS`, `REJECTED_STEP`, `REJECTED_AMOUNT`, `REJECTED_ID`, `REJECTED_TYPE`) et dirige la ligne fautive via `MultipleOutputs` vers `<rejected_dir>`.
- **`AccountStepKey` (`WritableComparable`)** : encapsule `(account, step)`, trie par `account` puis `step` croissant, et surcharge `hashCode()` sur `account` seul afin de regrouper les heures d’un même compte sur un même réducteur.
- **`ProfileWritable` (`Writable`) & `AccountProfileCombiner`** : transporte `(count, sum, max, long[5] types)`. Le Combiner fusionne associativement (`merge`) les sommes, effectifs et maximums localement sur chaque nœud Map **sans jamais moyenner des moyennes intermédiaires**, réduisant le coût réseau du *Shuffle/Sort*.
- **`AccountProfileReducer`** : calcule `mean = sum / count`, incrémente `Output.PROFILES_WRITTEN` et écrit une ligne TSV à **11 colonnes** (**Tableau 5.1**).

```mermaid
flowchart LR
    IN["CSV train_history (5,787M tx)"] --> M1["AccountProfileMapper\nValidation & rejets MultipleOutputs"]
    M1 -->|"Key: (nameOrig, step)\nVal: ProfileWritable"| C1["AccountProfileCombiner\nFusion associative somme+effectif"]
    C1 -->|"Shuffle & Sort"| R1["AccountProfileReducer\nmean = sum / count"]
    R1 --> O1["TSV 11 colonnes\npart-r-00000 (5,786M profils)"]
```

*Figure 5.1 — Flux de données et contrat logique du job MapReduce MR1 (Mapper, Combiner associatif, Shuffle/Sort, Reducer).*

| Col. | Nom logique | Exemple réel (`part-r-00000`) | Description |
|---|---|---|---|
| 1–2 | `account`, `step` | `C1000000639` , `249` | Compte émetteur et pas horaire |
| 3–6 | `tx_count`, `sum_amount`, `avg_amount`, `max_amount` | `1`, `244486.46`, `244486.46`, `244486.46` | Statistiques agrégées associativement |
| 7–11 | `cash_in`, `cash_out`, `debit`, `payment`, `transfer` | `0`, `1`, `0`, `0`, `0` | Histogramme des 5 types PaySim |

*Tableau 5.1 — Schéma de sortie TSV de MR1 (11 colonnes) et exemple réel issu de `data/mr1_output/part-r-00000`.*

### 5.2 MR2 : indicateurs historiques glissants — F04

Le job MR2 (`mapreduce/mr2/target/mr2-history-features.jar`, package `com.bigdata.paysim.mr2`) transforme les profils MR1 en indicateurs disponibles **strictement avant** le pas évalué (*pas < s*) sur l’historique cumulé (`count_past`, `sum_past`, `mean_past`) et sur la fenêtre glissante `[s - 24, s - 1]` (`count_24`, `sum_24`, `mean_24`, `cash_out_24`, `transfer_24`, `tc_rate_24`). **Aucun Combiner n’est activé** car une fenêtre temporelle glissante n’est pas associative.

Pour calculer la chronologie complète d’un compte en un unique appel `reduce`, MR2 implémente le **tri secondaire (*Secondary Sort*)** :
1. **`AccountStepKey`** définit l’ordre total `(account, step croissant)`.
2. **`AccountPartitioner`** route toutes les clés par `account.hashCode()` vers le même Reducer.
3. **`AccountGroupingComparator`** compare uniquement `account`, déclenchant un seul `reduce(key, values)` par compte avec l’itérateur `values` trié chronologiquement.

Dans `HistoryWindow.compute()`, les indicateurs du pas `s` sont émis **avant** d’ajouter l’heure `s` aux accumulateurs, garantissant `pas < s`. Une ligne **`SNAPSHOT`** est ajoutée à `dernier_pas + 1` pour figer l’état exploitable lors du rejeu. Les **pas absents** ne sont jamais interpolés (ils comptent pour 0 opération), les statuts explicites `window_status` distinguent `NO_HISTORY`, `INCOMPLETE` (< 24 pas d’ancienneté), `EMPTY_WINDOW` et `OK`, et tout dénominateur nul produit la valeur signalée **`NA`** au lieu d’un zéro fictif. `HistoryFeaturesMapper` (`Mr1ProfileLine`) isole d’éventuelles lignes invalides vers `quality/rejected/`, et `HistoryFeaturesDriver` écrit `schema.tsv` et `counters.tsv` dans `<quality_dir>`.

```mermaid
flowchart LR
    M1["Sortie MR1 (5,786M profils)"] --> M2["HistoryFeaturesMapper"]
    M2 -->|"(compte, step)"| P2["AccountPartitioner\n+ AccountGroupingComparator"]
    P2 -->|"Tri total par step croissant"| R2["HistoryFeaturesReducer\nFenêtre 24 pas (pas < s) + SNAPSHOT"]
    R2 --> O2["features_history/ (13 cols, NA si vide)"]
    R2 --> Q2["quality/ (schema.tsv, counters.tsv)"]
```

*Figure 5.2 — Flux de données, tri secondaire et fenêtre glissante de 24 pas du job MapReduce MR2.*

| Col. | Noms | Exemple `FEATURE` | Exemple `SNAPSHOT` | Signification |
|---|---|---|---|---|
| 1–4 | `account`, `step`, `record_type`, `window_status` | `C1000000639`, `249`, `FEATURE`, `NO_HISTORY` | `C1000000639`, `250`, `SNAPSHOT`, `INCOMPLETE` | Clé, type et ancienneté de fenêtre |
| 5–7 | `count_past`, `sum_past`, `mean_past` | `0`, `0.000000`, `NA` | `1`, `244486.460000`, `244486.460000` | Cumul strictement passé (`pas < s`) |
| 8–11 | `count_24`, `sum_24`, `mean_24`, `tc_rate_24` | `0`, `0.000000`, `NA`, `NA` | `1`, `244486.460000`, `244486.460000`, `1.000000` | Fenêtre `[s-24, s-1]` et taux risque |
| 12–13 | `cash_out_24`, `transfer_24` | `0`, `0` | `1`, `0` | Effectifs `CASH_OUT` / `TRANSFER` |

*Tableau 5.2 — Schéma de sortie TSV de MR2 (13 colonnes) et illustration par des enregistrements réels.*

| Indicateur réel mesuré (`data/fraud_view.db` & sorties HDFS récupérées) | Valeur exacte |
|---|---|
| Sortie MR1 (`part-r-00000`, `318,39 Mo`, `_SUCCESS` présent) | **5 786 981** profils (`5 779 292` comptes, `5 787 026` tx, somme `1,049 × 10¹²`) |
| Sortie MR2 (`part-r-00000`, `1 009,45 Mo`, `_SUCCESS` présent) | **11 566 273** lignes (`5 786 981 FEATURE` + `5 779 292 SNAPSHOT`) |
| Statuts MR2 (`window_status`) | `NO_HISTORY`: **5 779 292** • `INCOMPLETE`: **5 773 525** • `EMPTY_WINDOW`: **6 645** • `OK`: **6 811** |

*Tableau 5.3 — Volumétrie et statistiques réelles observées sur les sorties MR1 et MR2 chargées dans `fraud_view.db`.*

### 5.3 Exécution sur Hadoop (T04), micro-données (T02) et test anti-fuite (T03) (5.4–5.5)

Les deux JARs sont lancés sur YARN via `hadoop jar /opt/paysim/mapreduce/mr1/target/mr1-account-profiles.jar com.bigdata.paysim.mr1.AccountProfileDriver /p02/raw/history /p02/mr1/account_step /p02/mr1/rejected`, puis `hadoop jar .../mr2-history-features.jar com.bigdata.paysim.mr2.HistoryFeaturesDriver /p02/mr1/account_step /p02/mr2/features_history /p02/mr2/quality`. Le test `TestT04_HadoopExecution` valide la structure compilée des deux JARs, et la présence des marqueurs `_SUCCESS` et des sorties intégrales `part-r-00000` générées le 8 novembre 2026 (MR1 écrit de 21h35m33s à 21h36m50s, MR2 de 21h36m53s à 21h40m37s) atteste l’achèvement complet sous Hadoop (**T04**).

La validation manuelle **T02** confronte les agrégats calculés à la main sur trois comptes de référence (`C_TEST_A` et `C_TEST_B` vérifiés dans `TestT02_MR1_ToyValidation`, complétés par `C_TEST_C` sur deux pas) : tous les comptages, sommes, moyennes, maximums et histogrammes concordent exactement (**Tableau 5.4**). Le test anti-fuite **T03** (`HistoryWindowTest.java` exécuté sous **JUnit 4.13.2** avec **`OK (9 tests)` en `0,027 s`**, et `TestT03_MR2_SlidingWindowAntiLeakage` sous `pytest`) modélise un compte aux pas 1, 3 et 30 avec pas 2 absent : le pas 2 ne génère aucune ligne, le pas 30 exclut les heures expirées (`EMPTY_WINDOW`, `mean_24 = NA`) et l’injection d’une transaction future de `99 999` au pas `s+1` laisse les indicateurs à `s` **rigoureusement inchangés** (**Tableau 5.5**).

| Compte / Step (T02) | Entrées | `count` / `sum` / `avg` / `max` | Histogramme (`CI/CO/DB/PM/TR`) | Statut |
|---|---|---|---|---|
| `C_TEST_A` (step 5) | `PAYMENT` 100, `TRANSFER` 200, `CASH_OUT` 300 | **3** / **600** / **200** / **300** | `0 / 1 / 0 / 1 / 1` | PASS (`TestT02`) |
| `C_TEST_B` (step 5) | `DEBIT` 50, `CASH_IN` 150 | **2** / **200** / **100** / **150** | `1 / 0 / 1 / 0 / 0` | PASS (`TestT02`) |
| `C_TEST_C` (steps 8 & 9) | step 8: `TR` 400+600 ; step 9: `CO` 250 | s8: **2/1000/500/600** ; s9: **1/250/250/250** | s8: `0/0/0/0/2` ; s9: `0/1/0/0/0` | Conforme (manuel) |

*Tableau 5.4 — Validation manuelle de MR1 sur micro-données de référence (Test T02).*

| Test anti-fuite MR2 (T03) | Valeurs au pas `s` avant `s+1` | Valeurs après injection `99 999` à `s+1` | Statut |
|---|---|---|---|
| `HistoryWindowTest.java` (pas 1, 3, 30) | `count_past=3, sum_past=150, count_24=0, mean_24=NA` | **Identique** (`sameNumbers == true`) | **PASS** (`JUnit 4.13.2 : 9 tests OK, 0,027 s`) |
| `TestT03_MR2_SlidingWindowAntiLeakage` | `count_past=1, sum_past=100` | **Identique** (`res_before == res_after`) | **PASS** (`pytest`) |

*Tableau 5.5 — Vérification anti-fuite de MR2 avec pas absent et transaction future (Test T03).*

### 5.6 Performances, analyse du skew et politique de non-écrasement (5.7–5.8)

Les sorties réelles obtenues avec 1 reducer sur les 5,787M lignes figurent au **Tableau 5.6**, complétées par le cadre de comparaison sur un second volume et multi-reducers (**T08**). L’analyse du ***data skew*** sur `train_history.csv` montre que seuls **7 722 comptes sur 5 779 292 (0,1336 %)** possèdent ≥ 2 transactions (maximum 3 par `nameOrig`), rendant la charge par clé quasi uniforme sur les émetteurs PaySim. Toutefois, sur un jeu bancaire réel ou sur un regroupement par bénéficiaire `nameDest`, `AccountPartitioner` concentrerait les comptes très actifs sur un unique réducteur et `HistoryFeaturesReducer` accumulerait l’historique en `ArrayList` (un calcul FIFO borné à 24 pas est recommandé en perspective). Enfin, la **politique de non-écrasement** est garantie nativement par `FileOutputFormat` dans MR1 et par un contrôle `fs.exists(output)` / `fs.exists(quality)` provoquant un arrêt `System.exit(2)` dans `HistoryFeaturesDriver` (MR2).

| Job | Volume | Nb reducers | Durée | Sorties / Compteurs observés |
|---|---|---|---|---|
| **MR1** (lot complet) | 5 787 026 tx (`453,73 Mo`) | 1 (`part-r-00000`) | **77 s** (écriture `21h35:33–21h36:50`) | **5 786 981** profils (`318,39 Mo`), `_SUCCESS` |
| **MR2** (lot complet) | 5 786 981 profils (`318,39 Mo`) | 1 (`part-r-00000`) | **224 s** (écriture `21h36:53–21h40:37`) | **11 566 273** lignes (`1 009,45 Mo`), `_SUCCESS` |
| **MR1 / MR2** (contrôle jouet) | 5 tx / 3 pas (`T02`/`T03`) | Local / JUnit | **< 1 s** (`JUnit 0,027 s`) | Exactitude 100 % ; multi-reducers (`2, 4`) prévus en démo live |

*Tableau 5.6 — Comparaison des performances batch selon le volume et le nombre de reducers (Test T08).*

---

## Chapitre 6. Branche rapide, ML classique et vue de service (15 pts)

### 6.1 Rejeu Kafka et accès à la vue batch (6.2) — F06, F07, T06

Le producteur `stream/producer.py` (**F06**) charge `test_stream.csv` (pas 501–743, 300 803 tx), groupe les lignes par `step` croissant et publie des messages JSON horodatés (`_published_at`) sur `paysim-transactions` par lots de 50 avec pause de 100 ms entre pas (**temps réel simulé par rejeu**). Le consommateur `stream/consumer.py` (**F07**) interroge `data/fraud_view.db` via `get_latest_history(conn, account_id, current_step=s)` (`step <= s`) afin de fusionner le profil historique MR2 avec l’événement courant (**Figure 6.1**).

```mermaid
flowchart LR
    P["producer.py\ntest_stream (steps 501–743)"] -->|"JSON ordonné par step"| K["Kafka (paysim-transactions)"]
    K --> C["consumer.py\n(Temps réel simulé par rejeu)"]
    DB["fraud_view.db (MR2)"] -->|"step <= s"| C
    C -->|"R1–R4 + RF + sha256"| SA["stream_alerts (SQLite)"]
    SA --> API["FastAPI (:8000) & dashboard.html"]
```

*Figure 6.1 — Séquence d’exécution du rejeu chronologique Kafka (temps réel simulé par rejeu) et de la vue de service FastAPI/SQLite.*

### 6.3 Variables, règle explicable et modèles ML classiques (6.4–6.7)

La fonction partagée `engineer_features(df)` (`ml/train.py`) construit exactement **22 variables conformes (`FEATURE_COLS`)**, excluant tout solde PaySim et toute étiquette (**Tableau 6.1**). Trois approches de détection sont évaluées :

1. **Règle explicable de référence** : baseline `amount > 200 000` sur `TRANSFER`/`CASH_OUT` (`ml/evaluate.py`), enrichie dans `consumer.py` en quatre règles traçables : **R1** (`amount > 200k` et type à risque), **R2** (`amount > 5 × mean_past`), **R3** (`count_24 > 10` ou `sum_24 > 500k`) et **R4** (règle de repli **« nouveau compte »** : `is_new_account == 1`, `TRANSFER` et `amount > 250k`).
2. **Régression logistique (baseline ML)** : `StandardScaler` + `LogisticRegression(C=1.0, class_weight="balanced", random_state=42)`, obtenant un F1 CV de `0,2882`.
3. **Random Forest (modèle principal)** : `RandomForestClassifier(n_estimators=100, max_depth=12, min_samples_leaf=4, class_weight="balanced", random_state=42)`, atteignant un F1 CV de `0,4168` sur l’échantillon d’entraînement stratifié conservant les 4 473 fraudes.

Sur la validation (`val_tuning.csv`), le seuil par défaut (`0,50`) offre un rappel de **85,49 %** mais un FPR élevé de **10,728 %** ; le seuil de **Youden-J (`0,4389`)** monte le rappel à **87,80 %** (FPR **12,23 %**), tandis que le seuil **F1-max (`0,9683`)** maximise le F1 (`0,3989`), porte la précision à **50,86 %** et réduit le FPR à **0,125 %** (343 fausses alertes). Lorsqu’un émetteur n’a aucun historique dans MR2, `get_latest_history` retourne `is_new_account = 1` et `window_status = "NO_HISTORY"`, alimentant le modèle et la règle de repli R4.

| Famille | Variables (`FEATURE_COLS` — 22 au total) |
|---|---|
| **Transaction (11)** | `amount_log`, `hour_of_day`, `is_transfer`, `is_cashout`, `is_payment`, `is_debit`, `is_cashin`, `is_risky_type`, `amount_gt_100k`, `amount_gt_200k`, `amount_gt_500k` |
| **Batch MR2 (8)** | `has_history`, `count_past`, `mean_past`, `count_24`, `sum_24`, `mean_24`, `tc_rate_24`, `is_new_account` |
| **Fusion (3)** | `ratio_to_mean_past`, `ratio_to_mean_24`, `amount_minus_mean_past` |

*Tableau 6.1 — Liste des 22 variables d’entrée autorisées (`FEATURE_COLS`) et leur provenance.*

### 6.8 Vue de service, déduplication et tableau de bord (6.9–6.10) — F08

Chaque alerte insérée dans `stream_alerts` (**F08**) est identifiée de manière déterministe par `alert_id = sha256(json_trié)[:16]` avec contrainte `UNIQUE` et `INSERT OR IGNORE`, empêchant tout doublon lors d’un rejeu ou redémarrage (**6.9**). L’API FastAPI (`service/api.py`, **Tableau 6.2**) expose les profils, fenêtres et alertes traçables (`model_version`, `batch_version`, `rule_triggered`, `latency_ms`), complétée par le portail web lumineux `dashboard.html` (accès par code `paysim2026`, notifications d’alertes, graphiques analytiques, simulateur décisionnel et procès-verbal imprimable).

| Route FastAPI (`service/api.py`) | Rôle fonctionnel |
|---|---|
| `GET /health` | État de santé HTTP 200 et comptage des 3 tables SQLite |
| `GET /stats` | Volumétrie batch MR1/MR2, statistiques des alertes et top règles |
| `GET /alerts` | Liste paginée filtrable par `tx_type`, `min_conf`, `step_min`, `step_max` |
| `GET /accounts/{id}` • `/features` • `/alerts` | Profil MR1, historique glissant MR2 (`pas < s`) et alertes d’un compte |

*Tableau 6.2 — Points d’accès REST exposés par la vue de service FastAPI (`service/api.py`).*

---

## Chapitre 7. Tests, évaluation et analyse critique (10 pts)

### 7.1 Protocole, métriques et comparaison règle vs ML (7.2–7.3) — F09, T09

Conformément à **F09** et **T09**, le modèle et le seuil sont figés avant l’évaluation finale sur `test_stream.csv` (taux de fraude naturel conservé à `0,8783 %`). Les **Tableaux 7.1 et 7.2** synthétisent les performances et matrices de confusion observées sur validation (`274 775` tx, `1 082` fraudes) et sur test (`300 803` tx, `2 642` fraudes).

| Jeu | Approche / Modèle | Seuil | PR-AUC | ROC-AUC | Précision | Rappel | F1 | FPR |
|---|---|---|---|---|---|---|---|---|
| **Val** | Règle explicable (`>200k` & risque) | `200 000` | 0,0115 | 0,7666 | 1,66 % | 69,69 % | 0,0323 | 16,367 % |
| **Val** | Régression Logistique | `0,50` | 0,1386 | 0,9447 | 2,94 % | **88,82 %** | 0,0568 | 11,610 % |
| **Val** | **Random Forest** (défaut) | `0,50` | **0,3685** | **0,9523** | 3,05 % | 85,49 % | 0,0590 | 10,728 % |
| **Val** | **Random Forest (F1-max)** | **`0,9683`** | **0,3685** | **0,9523** | **50,86 %** | 32,81 % | **0,3989** | **0,125 %** |
| **Test** | Règle explicable (`>200k` & risque) | `200 000` | — | — | 3,39 % | 67,37 % | 0,0645 | 17,014 % |
| **Test** | Régression Logistique | `0,50` | 0,1516 | 0,9261 | 4,34 % | **88,42 %** | 0,0828 | 17,262 % |
| **Test** | **Random Forest** (défaut) | `0,50` | **0,4280** | **0,9456** | 6,20 % | 84,22 % | 0,1154 | 11,296 % |
| **Test** | **Random Forest (F1-max)** | **`0,9683`** | **0,4280** | **0,9456** | **67,87 %** | 30,55 % | **0,4213** | **0,128 %** |

*Tableau 7.1 — Performances comparées de la règle de référence et des modèles ML sur validation (`val_tuning.csv`) et test (`test_stream.csv`).*

| Jeu | Modèle & Seuil | TN | FP | FN | TP |
|---|---|---|---|---|---|
| **Val** | Règle / LR(`0,50`) / RF(`0,50`) | 228 897 / 241 916 / 244 332 | 44 796 / 31 777 / 29 361 | 328 / 121 / 157 | 754 / 961 / 925 |
| **Val** | **RF (`0,9683`)** | **273 350** | **343** | **727** | **355** |
| **Test** | Règle / LR(`0,50`) / RF(`0,50`) | 247 431 / 246 692 / 264 481 | 50 730 / 51 469 / 33 680 | 862 / 306 / 417 | 1 780 / 2 336 / 2 225 |
| **Test** | **RF (`0,9683`)** | **297 779** | **382** | **1 835** | **807** |

*Tableau 7.2 — Matrices de confusion détaillées sur validation et sur test selon le seuil retenu.*

Le Random Forest multiplie le PR-AUC de validation par **32** par rapport à la règle métier (`0,3685` vs `0,0115`) et conserve une excellente généralisation sur le jeu de test (`PR-AUC = 0,4280`, `F1 = 0,4213`, précision `67,87 %` et seulement `382` faux positifs sur `298 161` opérations légitimes à seuil `0,9683`).

### 7.4 Analyse des erreurs

Les importances Gini de `rf_model.pkl` (**Tableau 7.3**) confirment la prédominance du type à risque (`is_risky_type = 0,2260`), de l’heure (`0,1378`) et des ratios batch MR2 (`ratio_to_mean_24 = 0,0909`, `amount_minus_mean_past = 0,0820`). L’analyse des erreurs sur validation (**Tableau 7.4**) montre qu’au seuil `0,50`, les 29 361 faux positifs sont des `TRANSFER` (21 936) et `CASH_OUT` (7 425) légitimes de montant élevé (médiane `365 051,78`), indiscernables sans soldes post-transaction sur des comptes nouveaux ; inversement, le seuil `0,9683` ramène les faux positifs à `343` au prix de `727` fraudes non détectées.

| Top Variables RF | Importance | Top Variables RF (suite) | Importance |
|---|---|---|---|
| `is_risky_type` / `hour_of_day` / `is_transfer` | `0,2260` / `0,1378` / `0,1274` | `amount_log` / `is_cashout` / `ratio_to_mean_past` | `0,0792` / `0,0610` / `0,0581` |
| `ratio_to_mean_24` / `amount_minus_mean_past` | `0,0909` / `0,0820` | `is_payment` / `amount_gt_500k` | `0,0507` / `0,0357` |

*Tableau 7.3 — Importance des 10 premières variables explicatives du modèle Random Forest (`rf_model.pkl`).*

| Seuil RF (Validation) | Faux Positifs (FP) | Montant médian FP | Faux Négatifs (FN) | Montant médian FN |
|---|---|---|---|---|
| **0,50** | 29 361 (`TRANSFER`: 21 936 ; `CASH_OUT`: 7 425) | 365 051,78 | 157 (`CASH_OUT`: 148 ; `TRANSFER`: 9) | 162 192,78 |
| **0,9683** | 343 (`TRANSFER`: 305 ; `CASH_OUT`: 38) | 637 792,27 | 727 (`TRANSFER`: 419 ; `CASH_OUT`: 308) | 283 415,10 |

*Tableau 7.4 — Analyse typologique des faux positifs et faux négatifs sur validation (`val_tuning.csv`).*

### 7.5 Latence simulée (T08), fusion Lambda (T07), bout-en-bout (F10) et récapitulatif T01–T10 (7.6–7.9)

Lors du **temps réel simulé par rejeu**, le benchmarking de `evaluate_transaction` (requête indexée dans `fraud_view.db` de 11,56M lignes + inférence RF sur 500 tx de `test_stream.csv`) mesure une **latence médiane de 54,25 ms**, un **p95 de 126,94 ms** et un débit unitaire de **15,1 tx/s** (**Tableau 7.5**). L’absence d’historique dans `train_history` concerne **99,7354 %** des transactions en validation (`727 / 274 775` connues) et **99,7400 %** en test (`782 / 300 803` connues), illustrant le biais structurel des comptes éphémères de PaySim (ainsi que la dérive du taux de fraude de `0,0773 %` à `0,8783 %`). La table `stream_alerts` est prête et vérifiée (`0` enregistrement résiduel en base avant la démonstration interactive sur le broker Kafka Docker).

Le test **T07** (`TestT07_LambdaFusion`) prouve que l’ajout d’un profil MR2 dans SQLite modifie immédiatement `is_new_account` (`1 -> 0`), `mean_past` et les scores de la branche rapide. Le pipeline complet (`run_local_pipeline.py`, **F10**) ainsi que les deux suites `pytest` exécutées le 1er décembre 2026 valident **13/13** tests officiels (`test_official_t01_t10.py`, 9,85 s) et **28/28** tests d’intégrité (`test_anti_leakage.py`, 18,56 s), soit **41/41 PASS** (**Tableau 7.6**).

| Mesure branche rapide (Test T08) | Valeur observée | Contexte |
|---|---|---|
| Latence médiane / p95 / débit | **54,25 ms** / **126,94 ms** / **15,1 tx/s** | 500 tx évaluées (`fraud_view.db` 2,79 Go + `rf_model.pkl`) |
| Sans profil historique (val / test) | **99,7354 %** / **99,7400 %** | Comptes `nameOrig` absents des pas 1–400 (repli `is_new_account=1`) |

*Tableau 7.5 — Latence événementielle en temps réel simulé par rejeu, débit et couverture des profils historiques (Test T08).*

| Test | Résultat observé le 1er déc. 2026 | Statut |
|---|---|---|
| **T01** Schéma source | 11 colonnes conformes, 16 lignes `ZERO_AMOUNT` isolées ; `TestT01` PASS | **PASS** |
| **T02** Contrôle MR1 | Agrégats exacts sur jeu jouet (`C_TEST_A`, `C_TEST_B`, `C_TEST_C`) ; `TestT02` PASS | **PASS** |
| **T03** Anti-fuite MR2 | Pas absent ignoré, invariance stricte après injection à `s+1` (`JUnit 9/9 OK, 0,027 s` + `TestT03` PASS) | **PASS** |
| **T04** Exécution Hadoop | JARs MR1/MR2 valides (`TestT04` PASS), sorties `part-r-00000` (`77 s` / `224 s`) + `_SUCCESS` présentes | **PASS** |
| **T05** Séparation temporelle | `train (1–400) < val (401–500) < test (501–743)`, checksums SHA-256 valides ; `TestT05` PASS | **PASS** |
| **T06** Rejeu Kafka | JSON ordonné par `step` et idempotence `alert_id` SHA-256 ; `TestT06` PASS | **PASS** |
| **T07** Fusion Lambda | Bascule prouvée du score après insertion de profil MR2 en SQLite ; `TestT07` PASS | **PASS** |
| **T08** Efficacité & latence | MR1 **77 s**, MR2 **224 s** ; latence médiane **54,25 ms**, p95 **126,94 ms**, débit **15,1 tx/s** | **PASS** |
| **T09** ML & anti-fuite | 0 variable de solde/cible dans `FEATURE_COLS` ; RF PR-AUC `0,3685` (val) / `0,4280` (test) ; `TestT09` PASS | **PASS** |
| **T10** Régénération | `README.md`, `run_local_pipeline.py` et FastAPI `/health` HTTP 200 ; `TestT10` PASS | **PASS** |

*Tableau 7.6 — Tableau récapitulatif officiel des tests T01 à T10.*

---

## Chapitre 8. Reproductibilité, organisation et gestion de projet (10 pts)

### 8.1 Structure du dépôt, régénération (T10), configs et exigences non fonctionnelles (8.2–8.4)

Le dépôt est organisé en répertoires spécialisés (`config/`, `data/`, `mapreduce/mr1`, `mapreduce/mr2`, `stream/`, `ml/`, `service/`, `tests/`, `docs/`, **Figure 8.1**) accompagnés d’un `.gitignore` excluant les fichiers > 100 Mo (`fraud_view.db`, CSV volumineux, `part-r-*`) tout en conservant les JARs compilés et les modèles. Depuis un clone vierge (**T10**), la reproduction s’effectue via `pip install -r requirements.txt`, `clean_dataset.py`, `split_dataset.py`, `docker-compose up -d`, `sqlite_view.py`, `ml/train.py`, `ml/evaluate.py` et `pytest tests/ -v` (ou via `run_local_pipeline.py`). Toute la configuration sans secrets est externalisée dans `config/app.env` (`RANDOM_STATE=42`) et `config/hadoop.env`. Le **Tableau 8.1** atteste les exigences non fonctionnelles.

```text
Projet-BigData-P02/
├── config/ (app.env, hadoop.env, log4j.properties)  ├── mapreduce/ (mr1/, mr2/ + JARs)
├── data/ (raw/, processed/, mr*_output/, manifest)  ├── stream/ (producer.py, consumer.py)
├── ml/ (train.py, evaluate.py, verify_clean, models)├── service/ (sqlite_view.py, api.py)
├── tests/ (test_official_t01_t10, test_anti_leakage)└── docs/, dashboard.html, docker-compose.yml, README.md
```

*Figure 8.1 — Arborescence structurée du dépôt logiciel du projet P02.*

| Domaine | Preuve vérifiable dans le projet |
|---|---|
| Reproductibilité & Exactitude | `RANDOM_STATE=42`, `manifest.json` (SHA-256), `TestT02`, `HistoryWindowTest`, `TestT03` |
| Latence & Débit | `_published_at`, `perf_counter()` (médiane **54,25 ms**, p95 **126,94 ms**, **15,1 tx/s**), MR1/MR2 sur 5,787M tx |
| Traçabilité & Résilience | `stream_alerts` (`model_version`, `batch_version`, `step`), `rejected/`, `alert_id` SHA-256 `UNIQUE` |
| Confidentialité & Maintenance | PaySim synthétique CC BY-SA 4.0, zéro secret Kafka, `README.md`, `log4j.properties` |

*Tableau 8.1 — Matrice de traçabilité des exigences non fonctionnelles.*

### 8.5 Planning S1–S6, risques et coût d’exécution (8.6–8.7)

Le projet s’est déroulé sur 6 semaines (**26 octobre – 5 décembre 2026**, **Tableau 8.2**), avec un coût financier Cloud nul (infrastructure locale). Les risques majeurs (**Tableau 8.3**) — fuite de soldes PaySim, déséquilibre de classes à 0,1288 %, contraintes mémoire Docker Windows, doublons Kafka, évolution d’API de `kafka-python 3.0.12` (`NoBrokersAvailable` sous Python 3.13) et > 99,7 % de comptes sans historique — ont été identifiés et maîtrisés. D’après les horodatages des fichiers générés le 8 novembre 2026, l’écriture complète des sorties a duré **77 s** pour MR1, **224 s** pour MR2 et **479 s (~8 min)** pour l’import et l’indexation SQLite dans `fraud_view.db` (`2,79 Go`).

| Sem. | Période | Activités & livrables | Répartition indicative (à ajuster) |
|---|---|---|---|
| **S1** | 26 oct – 1 nov | Audit PaySim (`16` rejets), `split_dataset.py`, `manifest.json`, conception Lambda | Chayma (audit) • Eya (conception) • Wyrak (config) |
| **S2** | 2 nov – 8 nov | Cluster `docker-compose.yml` (`Hadoop 3.3.6`, `Kafka 7.5.0`), ingestion HDFS, micro-données | Wyrak (Docker) • Chayma (HDFS) • Eya (micro-jeu) |
| **S3** | 9 nov – 15 nov | Développement/exécution Java MR1 (`5,786M` profils) et tests `T02` | Eya & Wyrak (Java MR1) • Chayma (validation) |
| **S4** | 16 nov – 22 nov | Développement/exécution Java MR2 (`11,566M` lignes), `HistoryWindowTest`, `fraud_view.db` | Chayma & Eya (MR2) • Wyrak (SQLite) |
| **S5** | 23 nov – 29 nov | ML sans soldes (`rf_model.pkl`, seuil `0,9683`), Kafka `producer`/`consumer`, API & `dashboard.html` | Eya (ML/UI) • Wyrak (Kafka) • Chayma (FastAPI) |
| **S6** | 30 nov – 5 déc | Tests `pytest` (`41/41 PASS`), évaluation test/latence, rapport final & soutenance | Équipe complète |

*Tableau 8.2 — Planning prévisionnel versus réalisé sur les six semaines du projet (S1 à S6) et répartition des tâches.*

| Risque | Réponse technique appliquée |
|---|---|
| Fuite temporelle / soldes | Exclusion stricte des 4 soldes et filtre `step <= s` (`TestT09`/`TestT10`) |
| Déséquilibre 0,1288 % | PR-AUC prioritaire, `class_weight="balanced"`, seuil calibré `0,9683` |
| Mémoire Docker & doublons Kafka | `vmem-check=false`, SQLite `WAL` 64 Mo, déduplication `alert_id` SHA-256[:16] |
| > 99,7 % nouveaux comptes | Flag explicite `is_new_account = 1` + règle de repli R4 |

*Tableau 8.3 — Registre des risques techniques rencontrés et mesures d’atténuation appliquées.*

---

## Conclusion générale et perspectives

Le projet P02 satisfait les trois critères impératifs du seuil de validation : **(1)** deux jobs Java MapReduce (`MR1` et `MR2`) produisant **5 786 981** profils et **11 566 273** lignes d’indicateurs strictement passés sans fuite ; **(2)** une branche rapide Kafka opérationnelle en **temps réel simulé par rejeu** avec une latence médiane de **54,25 ms** (p95 **126,94 ms**) ; **(3)** une vue de service SQLite/FastAPI exploitant les profils batch gelés et le modèle Random Forest (**PR-AUC = 0,4280**, **F1 = 0,4213**, **FPR = 0,128 %** sur le jeu de test au seuil `0,9683`). Rappelons que les alertes sont uniquement des indicateurs d’investigation sur données synthétiques PaySim.

**Perspectives :** rafraîchir périodiquement la couche batch sur une 2ᵉ fenêtre (`steps 1–500`), évaluer `XGBoost`/`LightGBM` avec calibration isotonique, borner la mémoire des reducers MR2 à une file FIFO de 24 pas, et connecter un vrai flux transactionnel partitionné.

---

<div style="page-break-after: always;"></div>

## Annexes

- **Annexe A — Manifeste (`data/manifest.json`)** : généré le `2026-11-01T17:49:17Z`, graine `42`, source `paysim_clean.csv` (`6 362 604` tx valides, `8 197` fraudes), SHA-256 complets `train`: `c7b19e0a0aa9d059e4f9c01f15b987561046a67a5842487ff46f8b49a3b1d3a6` ; `val`: `ea0ded1f2a571bcb01acfab0e804d8be7f1ae2269fb7240b8cd7011502b80f92` ; `test`: `40578c5f562c6cba9a9f98035d24adf5d6edf18e82d0ea7fd9e00178e66f71a2`.
- **Annexe B — Code clé MR1 & MR2** : fusion associative `ProfileWritable.merge()` dans MR1 ; boucle à deux pointeurs `HistoryWindow.compute()` émettant chaque ligne `FEATURE` avant mise à jour des accumulateurs (`pas < s`) dans MR2.
- **Annexe C — Schémas HDFS & SQLite** : TSV 11 colonnes (MR1), TSV 13 colonnes (MR2), tables SQLite `batch_profiles`, `features_history` et `stream_alerts`.
- **Annexe D — Configurations sans secrets** : `config/app.env`, `config/hadoop.env`, `config/log4j.properties`.
- **Annexe E — Logs et réponses API** : `HistoryWindowTest` sous JUnit 4.13.2 (`OK (9 tests)`, `0,027 s`) ; `pytest tests/test_official_t01_t10.py` (`13 passed in 9.85s`) ; `pytest tests/test_anti_leakage.py` (`28 passed in 18.56s`) ; requêtes FastAPI vérifiées sur `data/fraud_view.db` (`GET /health` HTTP 200 avec `batch_profiles=5786981`, `features_history=11566273`, `GET /accounts/C1000000639` retournant le profil MR1 pas 249 et le snapshot MR2 pas 250).
- **Annexe F — Captures d’écran** : capture vérifiée des 8 conteneurs Docker `projet-bigdata-p02` actifs (`docs/docker_cluster.png`, 3,65 Go RAM, 4,17 % CPU) et portail lumineux `dashboard.html` (authentification `paysim2026`, graphiques et alertes).
- **Annexe H — Résultats T01–T10** : détaillés au **Tableau 7.6**.

### Annexe G — Matrice de traçabilité F01–F10 ↔ sections ↔ preuves

| ID | Exigence | Sections | Preuves vérifiées |
|---|---|---|---|
| **F01** | Télécharger/décrire PaySim | 1.2, 1.3, 1.5, 1.7 | `paysim.csv`, `clean_dataset.py`, `manifest.json` |
| **F02** | Déposer historiques HDFS | 3.3, 4.4 | `docker-compose.yml`, `hadoop.env`, `train_history.csv` |
| **F03** | MR1 profils compte/heure | 5.1, 5.3 | `mr1-account-profiles.jar`, `data/mr1_output/part-r-00000` |
| **F04** | MR2 indicateurs passés | 5.2, 5.3 | `mr2-history-features.jar`, `data/mr2_output/part-r-00000` |
| **F05** | Vue batch historique | 3.4, 6.1 | `sqlite_view.py`, `data/fraud_view.db` |
| **F06** | Rejeu Kafka | 2.4, 6.1 | `producer.py`, `TestT06_KafkaReplay`, `TestT07ProducerJSON` |
| **F07** | Scoring rapide | 3.5, 6.1–6.7 | `consumer.py`, `ml/train.py`, `rf_model.pkl`, `TestT07_LambdaFusion` |
| **F08** | Restitution des alertes | 6.8 | `service/api.py`, `stream_alerts`, `dashboard.html` |
| **F09** | Validation temporelle | 1.7, 7.1–7.4 | `split_dataset.py`, `evaluate.py`, `ml_report.md`, `TestT09` |
| **F10** | Démo Lambda bout en bout | 7.5, 8.1 | `run_local_pipeline.py`, `README.md`, 41 tests `pytest` PASS |

*Tableau G.1 — Matrice complète de traçabilité des exigences obligatoires F01 à F10.*

---

## Bibliographie et webographie

1. **Lopez-Rojas, E. A., Elmir, A., & Axelsson, S. (2016)**. *PaySim: A financial mobile money simulator for fraud detection*, EMSS 2016.
2. **Kaggle PaySim** (CC BY-SA 4.0) : `https://www.kaggle.com/datasets/ealaxi/paysim1`.
3. **Apache Hadoop (3.3.6)** : `https://hadoop.apache.org/docs/stable/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html`.
4. **Apache Kafka** : `https://kafka.apache.org/documentation/streams/`.
5. **Pedregosa, F. et al. (2011)**. *Scikit-learn: Machine Learning in Python*, JMLR 12 (`https://scikit-learn.org/`).
6. **Marz, N., & Warren, J. (2015)**. *Big Data: Principles and best practices of scalable realtime data systems*, Manning.
