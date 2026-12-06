# Rapport d'Évaluation Machine Learning — PaySim Fraud Detection

**Date de génération**: 2026-12-06 16:59 UTC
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
| **Random Forest** | 0.3685 | 0.9523 | 0.5086 | 0.3281 | 0.3989 | 0.00125 | `0.9683` |
| **Logistic Regression** | 0.1386 | 0.9447 | 0.1911 | 0.1978 | 0.1944 | 0.00331 | `0.9634` |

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
- **Précision** : `0.5086` (355 vraies alertes sur 698 alertes levées)
- **Rappel** : `0.3281` (355 fraudes détectées sur 1082 réelles)
- **F1-Score** : `0.3989`

**Matrice de Confusion** :
```
                  Prédit Normal    Prédit Fraude
  Réel Normal         273,350             343   (Fausses alertes)
  Réel Fraude             727             355   (Détectées)
```

```
              precision    recall  f1-score   support

      Normal       1.00      1.00      1.00    273693
      Fraude       0.51      0.33      0.40      1082

    accuracy                           1.00    274775
   macro avg       0.75      0.66      0.70    274775
weighted avg       1.00      1.00      1.00    274775

```

### Logistic Regression

- **PR-AUC** : `0.1386` (Métrique prioritaire en fort déséquilibre de classes)
- **Précision** : `0.1911` (214 vraies alertes sur 1120 alertes levées)
- **Rappel** : `0.1978` (214 fraudes détectées sur 1082 réelles)
- **F1-Score** : `0.1944`

**Matrice de Confusion** :
```
                  Prédit Normal    Prédit Fraude
  Réel Normal         272,787             906   (Fausses alertes)
  Réel Fraude             868             214   (Détectées)
```

```
              precision    recall  f1-score   support

      Normal       1.00      1.00      1.00    273693
      Fraude       0.19      0.20      0.19      1082

    accuracy                           0.99    274775
   macro avg       0.59      0.60      0.60    274775
weighted avg       0.99      0.99      0.99    274775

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