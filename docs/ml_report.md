# Rapport d'Évaluation Machine Learning — PaySim Fraud Detection

**Date de génération**: 2026-11-05 16:59 UTC
**Jeu d'évaluation**: `data/processed/val_tuning.csv` (steps 401 à 500)
**Volume**: 274,775 transactions | **Taux de fraude**: 0.394%

> [!IMPORTANT]
> Conformément au cahier des charges académique P02 :
> - Les soldes post-transaction (`oldbalanceOrg`, etc.) sont **strictement exclus**.
> - Seules les caractéristiques transactionnelles et les indicateurs temporels passés sont exploités.
> - Aucune fuite d'information future n'est permise.

---

## 📊 Synthèse Comparative des Approches

| Approche / Modèle | PR-AUC | ROC-AUC | Précision | Rappel | F1-Score | Taux Faux Positifs (FPR) | Seuil |
|---|---|---|---|---|---|---|---|
| **Règle Explicable (Baseline)** | 0.0115 | 0.7666 | 0.0166 | 0.6969 | 0.0323 | 0.16367 | `amount > 200,000` |
| **Random Forest** | 0.3685 | 0.9523 | 0.0305 | 0.8549 | 0.0590 | 0.10728 | `0.5` |
| **Logistic Regression** | 0.1386 | 0.9447 | 0.0294 | 0.8882 | 0.0568 | 0.11610 | `0.5` |

---

## 🔍 Détails par Approche

### Règle Explicable (Baseline)

- **PR-AUC** : `0.0115` (Métrique prioritaire en fort déséquilibre de classes)
- **Précision** : `0.0166` (754 vraies alertes sur 45550 alertes levées)
- **Rappel** : `0.6969` (754 fraudes détectées sur 1082 réelles)
- **F1-Score** : `0.0323`

**Matrice de Confusion** :
```
                  Prédit Normal    Prédit Fraude
  Réel Normal         228,897          44,796   (Fausses alertes)
  Réel Fraude             328             754   (Détectées)
```

```
Règle heuristique : Détecte 754 fraudes sur 1082 avec 44796 fausses alertes.
```

### Random Forest

- **PR-AUC** : `0.3685` (Métrique prioritaire en fort déséquilibre de classes)
- **Précision** : `0.0305` (925 vraies alertes sur 30286 alertes levées)
- **Rappel** : `0.8549` (925 fraudes détectées sur 1082 réelles)
- **F1-Score** : `0.0590`

**Matrice de Confusion** :
```
                  Prédit Normal    Prédit Fraude
  Réel Normal         244,332          29,361   (Fausses alertes)
  Réel Fraude             157             925   (Détectées)
```

```
              precision    recall  f1-score   support

      Normal       1.00      0.89      0.94    273693
      Fraude       0.03      0.85      0.06      1082

    accuracy                           0.89    274775
   macro avg       0.51      0.87      0.50    274775
weighted avg       1.00      0.89      0.94    274775

```

### Logistic Regression

- **PR-AUC** : `0.1386` (Métrique prioritaire en fort déséquilibre de classes)
- **Précision** : `0.0294` (961 vraies alertes sur 32738 alertes levées)
- **Rappel** : `0.8882` (961 fraudes détectées sur 1082 réelles)
- **F1-Score** : `0.0568`

**Matrice de Confusion** :
```
                  Prédit Normal    Prédit Fraude
  Réel Normal         241,916          31,777   (Fausses alertes)
  Réel Fraude             121             961   (Détectées)
```

```
              precision    recall  f1-score   support

      Normal       1.00      0.88      0.94    273693
      Fraude       0.03      0.89      0.06      1082

    accuracy                           0.88    274775
   macro avg       0.51      0.89      0.50    274775
weighted avg       1.00      0.88      0.93    274775

```

---

## 🛡️ Politique Anti-Fuite et Variables Utilisées

**Variables autorisées intégrées au modèle :**
- `amount_log`
- `hour_of_day`
- `is_transfer`
- `is_cashout`
- `is_payment`
- `is_debit`
- `is_cashin`
- `is_risky_type`
- `amount_gt_100k`
- `amount_gt_200k`
- `amount_gt_500k`
- `has_history`
- `count_past`
- `mean_past`
- `count_24`
- `sum_24`
- `mean_24`
- `tc_rate_24`
- `is_new_account`
- `ratio_to_mean_past`
- `ratio_to_mean_24`
- `amount_minus_mean_past`

**Variables explicitement bannies pour respecter l'intégrité de l'évaluation :**
- `oldbalanceOrg`, `newbalanceOrig`, `oldbalanceDest`, `newbalanceDest` (soldes post-transaction annulés)
- `isFraud` (réservé exclusivement à la vérité terrain)
- `isFlaggedFraud` (exclu des features d'apprentissage)
- `nameOrig`, `nameDest` (identifiants nominatifs arbitraires)