# Architecture Lambda — Détection de Fraudes PaySim

> **Projet P02 — Mastère 1 IA & Data Science (ISIMa)**  
> **Module Big Data — Dr. Ing. Takwa Ben Aïcha Gader**

---

## 1. Vue d'ensemble de l'Architecture Lambda

Ce document décrit l'architecture Lambda mise en œuvre pour le traitement massif et la détection d'opérations frauduleuses en temps réel simulé à partir du jeu de données PaySim (6.36 millions de transactions sur 744 pas horaires).

```
                               ┌─────────────────────────────────────────────────────────────┐
                               │                    SOURCE DE DONNÉES                        │
                               │                PaySim Synthetics CSV (6.36M tx)             │
                               └──────────────────────────────┬──────────────────────────────┘
                                                              │
                                                              ▼
                                                ┌───────────────────────────┐
                                                │     split_dataset.py      │
                                                │  Découpage temporel strict│
                                                └─────────────┬─────────────┘
                                                              │
                                            ┌─────────────────┴─────────────────┐
                                            │                                   │
                                            ▼                                   ▼
                             [Couche Batch : Historique]          [Couche Rapide : Rejeu Simulé]
                             train_history (steps 1–400)             test_stream (steps 501+)
                                            │                                   │
                                            ▼                                   ▼
                             ┌─────────────────────────────┐     ┌─────────────────────────────┐
                             │       Hadoop HDFS           │     │        Apache Kafka         │
                             │   /p02/raw/history/         │     │  Topic: paysim-transactions │
                             └──────────────┬──────────────┘     └──────────────┬──────────────┘
                                            │                                   │
                                            ▼                                   │
                             ┌─────────────────────────────┐                    │
                             │    Job MR1 (Java Hadoop)    │                    │
                             │  Profils horaires par compte│                    │
                             └──────────────┬──────────────┘                    │
                                            │                                   │
                                            ▼                                   │
                             ┌─────────────────────────────┐                    │
                             │    Job MR2 (Java Hadoop)    │                    │
                             │  Indicateurs glissants 24h  │                    │
                             │  (Strictement passé pas < s)│                    │
                             └──────────────┬──────────────┘                    │
                                            │                                   │
                                            ▼                                   │
                             ┌─────────────────────────────┐                    │
                             │        Vue Batch            │                    │
                             │   features_history (SQLite) │◄───────────────────┤
                             └──────────────┬──────────────┘     (Fusion Lambda)│
                                            │                                   ▼
                                            │                    ┌─────────────────────────────┐
                                            │                    │     consumer.py (Python)    │
                                            │                    │  • Interrogation Vue Batch  │
                                            │                    │  • Règle de ref. explicable │
                                            │                    │  • Scoring Random Forest    │
                                            │                    └──────────────┬──────────────┘
                                            │                                   │
                                            ▼                                   ▼
                             ┌─────────────────────────────────────────────────────────────────┐
                             │                     SERVING LAYER (FastAPI)                     │
                             │           GET /health, /stats, /alerts, /accounts/{id}          │
                             └─────────────────────────────────────────────────────────────────┘
```

---

## 2. Couche Batch — Hadoop MapReduce (Java)

La couche historique calcule périodiquement des profils comportementaux robustes et non biaisés.

### MR1 — Profils agrégés par compte émetteur et heure
* **Entrée** : `/p02/raw/history/` (`train_history.csv` nettoyé).
* **Mapper** : Parse `step`, `type`, `amount`, `nameOrig`. Émet la clé composite `(nameOrig, step)` et une valeur structurée `ProfileWritable(count=1, amount, typeIdx)`.
* **Combiner** : Combiner associatif agrégeant count, somme et histogramme de types sans moyenner de moyennes.
* **Reducer** : Calcule pour chaque `(compte, step)` :
  - `tx_count`, `sum_amount`, `avg_amount`, `max_amount`
  - Histogramme des types : `CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`.
* **Sortie** : TSV 11 colonnes sous `/p02/mr1/account_step/` et gestion des rejets sous `/p02/mr1/rejected/`.
* **Anti-fuite** : `isFraud` est strictement exclu de la sortie MR1.

### MR2 — Indicateurs historiques glissants 24h & strictly past
* **Entrée** : `/p02/mr1/account_step/`
* **Tri secondaire (*Secondary Sort*)** :
  - Clé composite `(account, step)`
  - `AccountPartitioner` : route toutes les heures d'un même compte vers le même réducteur.
  - `AccountGroupingComparator` : regroupe les profils par compte dans l'ordre chronologique des steps.
* **Reducer (`HistoryWindow`)** :
  - Pour chaque pas $s$, les fenêtres glissantes et cumulées ne sont calculées **qu'à partir des pas strictement antérieurs ($pas < s$)**.
  - Gestion des heures absentes et des fenêtres incomplètes (`window_status` : `NO_HISTORY`, `INCOMPLETE`, `EMPTY_WINDOW`, `OK`).
  - Ligne de synthèse `SNAPSHOT` générée à $dernier\_step + 1$ pour figer l'état utilisable lors du rejeu.
* **Sortie** : TSV 13 colonnes sous `/p02/mr2/features_history/` et compteurs de qualité dans `/p02/mr2/quality/`.

---

## 3. Couche Rapide — Apache Kafka Streaming

La couche rapide simule la réception d'opérations en temps réel et applique une détection à faible latence sans relancer de job MapReduce.

### Producteur Kafka (`producer.py`)
- Rejoue chronologiquement le fichier `test_stream.csv` (steps 501+).
- Regroupe les transactions par step pour conserver l'ordre temporel stable.
- Publie les événements sérialisés en JSON dans le topic `paysim-transactions`.

### Consommateur Kafka & Fusion Lambda (`consumer.py`)
Pour chaque transaction reçue à l'instant simulé $step$ :
1. **Consultation de la Vue Batch** : Requête SQLite dans `features_history` pour récupérer les caractéristiques passées du compte émetteur avec la clause $step_{history} \le step_{transaction}$ (anti-fuite absolue).
2. **Scoring Hybride** :
   - **Règle explicable de référence** : Seuil de montant sur type à risque (`TRANSFER`, `CASH_OUT`) et écart relatif à la moyenne historique ($amount > 5 \times mean\_past$).
   - **Modèle Machine Learning Classique** : Inférence par `RandomForestClassifier` avec calcul de probabilité $P(\text{fraude})$.
3. **Restitution des Alertes** : Si le score dépasse le seuil optimisé sur validation, l'alerte est insérée dans la table `stream_alerts` avec le score, la latence simulée (en ms), et le motif exact d'alerte.

---

## 4. Couche Machine Learning Classique & Politique Anti-Fuite

### Exclusions formelles du Cahier des Charges
Conformément aux directives académiques P02 :
- **Variables de solde bannies** : `oldbalanceOrg`, `newbalanceOrig`, `oldbalanceDest`, `newbalanceDest` sont **totalement exclues** de la prédiction car la documentation PaySim indique que les soldes post-fraude subissent des annulations rétrospectives qui constitueraient une fuite artificielle.
- **Identifiants nominatifs** : `nameOrig` et `nameDest` ne sont jamais utilisés comme variables directes.
- **Variables cibles** : `isFraud` est réservé à la vérité terrain ($y$) ; `isFlaggedFraud` est exclu des entrées.

### Variables retenues (22 features sans fuite)
1. **Caractéristiques transactionnelles** :
   - `amount_log` : $\log(1 + amount)$
   - `hour_of_day` : $step \pmod{24}$
   - Flags binaires : `is_transfer`, `is_cashout`, `is_payment`, `is_debit`, `is_cashin`, `is_risky_type`
   - Seuils de montants : `amount_gt_100k`, `amount_gt_200k`, `amount_gt_500k`
2. **Caractéristiques issues de la Vue Batch MR2** :
   - `has_history` : Indicateur de présence dans le passé batch
   - `count_past`, `mean_past` : Volume et montant moyen historique
   - `count_24`, `sum_24`, `mean_24`, `tc_rate_24` : Activité sur les 24 heures glissantes
   - `is_new_account` : Flag binaire d'absence d'historique (gestion des nouveaux comptes)
   - `ratio_to_mean_past` : Ratio montant courant / moyenne historique
   - `ratio_to_mean_24` : Ratio montant courant / moyenne 24h
   - `amount_minus_mean_past` : Écart au profil historique

---

## 5. Serving Layer — SQLite & FastAPI

### Schéma relationnel
* **`batch_profiles`** (sorties MR1) :
  `(account_id, step, tx_count, sum_amount, avg_amount, max_amount, cash_in, cash_out, debit, payment, transfer)`
* **`features_history`** (sorties MR2) :
  `(account_id, step, record_type, window_status, count_past, sum_past, mean_past, count_24, sum_24, mean_24, tc_rate_24, cash_out_24, transfer_24)`
* **`stream_alerts`** (alertes temps réel) :
  `(alert_id, step, account_id, dest_id, amount, tx_type, score_ml, heuristic_alert, rule_triggered, confidence, model_version, batch_version, is_fraud_label, latency_ms, detected_at)`

### Points d'accès API REST
| Méthode | Route | Description |
|---|---|---|
| `GET` | `/health` | Statut de disponibilité de l'API et de la base SQLite |
| `GET` | `/stats` | Métriques globales (volumes batch, alertes streaming, top règles) |
| `GET` | `/alerts` | Liste paginée et filtrée des alertes de fraude |
| `GET` | `/accounts/{account_id}` | Profil historique agrégé MR1 et dernier état MR2 |
| `GET` | `/accounts/{account_id}/features`| Historique des fenêtres temporelles passées MR2 |
| `GET` | `/accounts/{account_id}/alerts` | Alertes de streaming enregistrées pour ce compte |

---

## 6. Validation et Suite de Tests (T01 à T10)

La conformité intégrale du système est vérifiée par les tests automatisés dans [`test_official_t01_t10.py`](file:///C:/Users/Eya/Downloads/Projet-BigData-P02/Projet-BigData-P02/tests/test_official_t01_t10.py) :
- **T01 — Schéma source** : Contrôle des 11 colonnes et détection des types aberrants.
- **T02 — Contrôle MR1** : Conformité exacte des agrégats calculés sur jeu de test jouet vs calcul manuel.
- **T03 — Anti-fuite MR2** : Preuve que les données au pas $s+1$ ne modifient pas les features au pas $s$.
- **T04 — Intégrité Hadoop** : Contrôle de la présence et structure des JARs exécutables MR1 et MR2.
- **T05 — Séparation temporelle** : Bornes $train (1–400) < val (401–500) < test (501–743)$ et SHA256 du manifeste.
- **T06 — Streaming Kafka** : Sérialisation JSON et déduplication stable par hash.
- **T07 — Fusion Lambda** : Preuve de l'impact direct de la mise à jour de la vue batch sur le scoring rapide.
- **T08 — Efficacité & Latence** : Mesure de la latence événementielle (médiane et percentile 95).
- **T09 — ML Classique** : Preuve d'absence totale des soldes interdits et validation des prédictions.
- **T10 — Régénération & Service** : Disponibilité de l'endpoint `/health` et reproductibilité globale.
