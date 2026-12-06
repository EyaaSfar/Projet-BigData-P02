#!/usr/bin/env python3
"""
evaluate.py — Évaluation des modèles ML Anti-Fraude Conformes
==============================================================
Architecture Lambda — Couche Machine Learning Classique

Compare :
  1. Règle Heuristique Explicable de référence (Baseline métier)
  2. Régression Logistique (Baseline ML classique)
  3. Random Forest (Modèle principal)

Calcule : PR-AUC, ROC-AUC, F1-Score, Précision, Rappel, Taux de Fausses Alertes,
          Matrice de Confusion, et Couverture des scores.
Génère le rapport complet : docs/ml_report.md.

Usage:
    python ml/evaluate.py [--val data/processed/val_tuning.csv]
                           [--models ml/models]
                           [--report docs/ml_report.md]
                           [--threshold 0.5]
"""

import argparse
import json
import logging
import os
import sys
import warnings
from datetime import datetime, timezone

import joblib
import numpy as np
import pandas as pd
from sklearn.metrics import (
    average_precision_score,
    classification_report,
    confusion_matrix,
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_auc_score,
)

warnings.filterwarnings("ignore")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("paysim.evaluate")

# Import du feature engineering conforme
sys.path.insert(0, os.path.dirname(__file__))
from train import FEATURE_COLS, engineer_features

# ---------------------------------------------------------------------------
# Évaluation d'une règle heuristique explicable
# ---------------------------------------------------------------------------
def evaluate_heuristic_rule(df: pd.DataFrame, y_true: pd.Series, amount_threshold: float = 200_000.0) -> dict:
    """
    Règle explicable de référence : montant > seuil sur type à risque (TRANSFER / CASH_OUT).
    """
    y_pred = (
        (df["amount"] > amount_threshold) &
        (df["type"].isin(["TRANSFER", "CASH_OUT"]))
    ).astype(int)

    cm = confusion_matrix(y_true, y_pred)
    tn, fp, fn, tp = cm.ravel()

    precision = float(precision_score(y_true, y_pred, zero_division=0))
    recall    = float(recall_score(y_true, y_pred, zero_division=0))
    f1        = float(f1_score(y_true, y_pred, zero_division=0))
    fpr       = float(fp / max(fp + tn, 1))

    logger.info("\n  --- Règle Explicable (Baseline Métier) ---")
    logger.info(f"  Critère : amount > {amount_threshold:,.0f} et type in (TRANSFER, CASH_OUT)")
    logger.info(f"  Précision: {precision:.4f} | Rappel: {recall:.4f} | F1: {f1:.4f} | FPR: {fpr:.5f}")

    return {
        "model_name": "Règle Explicable (Baseline)",
        "pr_auc": float(precision * recall) if (precision + recall) > 0 else 0.0,
        "roc_auc": float(0.5 * (recall + (1 - fpr))),
        "f1_score": f1,
        "precision": precision,
        "recall": recall,
        "fpr": fpr,
        "threshold": f"amount > {amount_threshold:,.0f}",
        "confusion_matrix": {"tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp)},
        "report_text": f"Règle heuristique : Détecte {tp} fraudes sur {tp+fn} avec {fp} fausses alertes."
    }

# ---------------------------------------------------------------------------
# Évaluation d'un modèle ML classique
# ---------------------------------------------------------------------------
def evaluate_model(
    model,
    X_val: pd.DataFrame,
    y_val: pd.Series,
    model_name: str,
    threshold: float = 0.5
) -> dict:
    y_proba = model.predict_proba(X_val)[:, 1]
    y_pred  = (y_proba >= threshold).astype(int)

    pr_auc   = float(average_precision_score(y_val, y_proba))
    roc_auc  = float(roc_auc_score(y_val, y_proba))
    f1       = float(f1_score(y_val, y_pred, zero_division=0))
    prec     = float(precision_score(y_val, y_pred, zero_division=0))
    rec      = float(recall_score(y_val, y_pred, zero_division=0))
    cm       = confusion_matrix(y_val, y_pred)
    report   = classification_report(y_val, y_pred, target_names=["Normal", "Fraude"], zero_division=0)

    tn, fp, fn, tp = cm.ravel()
    fpr = float(fp / max(fp + tn, 1))

    logger.info(f"\n  --- {model_name} (seuil={threshold}) ---")
    logger.info(f"  PR-AUC: {pr_auc:.4f} | ROC-AUC: {roc_auc:.4f} | F1: {f1:.4f}")
    logger.info(f"  Précision: {prec:.4f} | Rappel: {rec:.4f} | FPR: {fpr:.5f}")
    logger.info(f"  TN={tn:,}, FP={fp:,}, FN={fn:,}, TP={tp:,}")

    return {
        "model_name": model_name,
        "pr_auc":     pr_auc,
        "roc_auc":    roc_auc,
        "f1_score":   f1,
        "precision":  prec,
        "recall":     rec,
        "fpr":        fpr,
        "threshold":  str(threshold),
        "confusion_matrix": {"tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp)},
        "report_text": report
    }

# ---------------------------------------------------------------------------
# Génération du rapport Markdown
# ---------------------------------------------------------------------------
def generate_report(results: list[dict], meta: dict, output_path: str, n_val: int, fraud_pct: float):
    os.makedirs(os.path.dirname(output_path) if os.path.dirname(output_path) else ".", exist_ok=True)

    lines = [
        "# Rapport d'Évaluation Machine Learning — PaySim Fraud Detection",
        "",
        f"**Date de génération**: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}",
        f"**Jeu d'évaluation**: `data/processed/val_tuning.csv` (steps 401 à 500)",
        f"**Volume**: {n_val:,} transactions | **Taux de fraude**: {fraud_pct:.3f}%",
        "",
        "> [!IMPORTANT]",
        "> Conformément au cahier des charges académique P02 :",
        "> - Les soldes post-transaction (`oldbalanceOrg`, etc.) sont **strictement exclus**.",
        "> - Seules les caractéristiques transactionnelles et les indicateurs temporels passés sont exploités.",
        "> - Aucune fuite d'information future n'est permise.",
        "",
        "---",
        "",
        "## 📊 Synthèse Comparative des Approches",
        "",
        "| Approche / Modèle | PR-AUC | ROC-AUC | Précision | Rappel | F1-Score | Taux Faux Positifs (FPR) | Seuil |",
        "|---|---|---|---|---|---|---|---|",
    ]

    for r in results:
        lines.append(
            f"| **{r['model_name']}** | {r['pr_auc']:.4f} | {r['roc_auc']:.4f} | "
            f"{r['precision']:.4f} | {r['recall']:.4f} | {r['f1_score']:.4f} | "
            f"{r['fpr']:.5f} | `{r['threshold']}` |"
        )

    lines += ["", "---", "", "## 🔍 Détails par Approche", ""]

    for r in results:
        cm = r["confusion_matrix"]
        lines += [
            f"### {r['model_name']}",
            "",
            f"- **PR-AUC** : `{r['pr_auc']:.4f}` (Métrique prioritaire en fort déséquilibre de classes)",
            f"- **Précision** : `{r['precision']:.4f}` ({cm['tp']} vraies alertes sur {cm['tp']+cm['fp']} alertes levées)",
            f"- **Rappel** : `{r['recall']:.4f}` ({cm['tp']} fraudes détectées sur {cm['tp']+cm['fn']} réelles)",
            f"- **F1-Score** : `{r['f1_score']:.4f}`",
            "",
            "**Matrice de Confusion** :",
            "```",
            f"                  Prédit Normal    Prédit Fraude",
            f"  Réel Normal      {cm['tn']:>10,}      {cm['fp']:>10,}   (Fausses alertes)",
            f"  Réel Fraude      {cm['fn']:>10,}      {cm['tp']:>10,}   (Détectées)",
            "```",
            "",
            "```",
            r["report_text"],
            "```",
            "",
        ]

    lines += [
        "---",
        "",
        "## 🛡️ Politique Anti-Fuite et Variables Utilisées",
        "",
        "**Variables autorisées intégrées au modèle :**",
    ]
    for f in FEATURE_COLS:
        lines.append(f"- `{f}`")

    lines += [
        "",
        "**Variables explicitement bannies pour respecter l'intégrité de l'évaluation :**",
        "- `oldbalanceOrg`, `newbalanceOrig`, `oldbalanceDest`, `newbalanceDest` (soldes post-transaction annulés)",
        "- `isFraud` (réservé exclusivement à la vérité terrain)",
        "- `isFlaggedFraud` (exclu des features d'apprentissage)",
        "- `nameOrig`, `nameDest` (identifiants nominatifs arbitraires)",
    ]

    with open(output_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))

    logger.info(f"  ✓ Rapport généré avec succès : {output_path}")

# ---------------------------------------------------------------------------
# Point d'entrée
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="PaySim ML Evaluation Conforme")
    parser.add_argument("--val",       default="data/processed/val_tuning.csv")
    parser.add_argument("--models",    default="ml/models")
    parser.add_argument("--report",    default="docs/ml_report.md")
    parser.add_argument("--threshold", type=float, default=None)
    args = parser.parse_args()

    if not os.path.exists(args.val):
        logger.error(f"Fichier de validation non trouvé : {args.val}")
        sys.exit(1)

    logger.info(f"📂 Chargement du jeu de validation : {args.val}...")
    df_val = pd.read_csv(args.val)
    X_val  = engineer_features(df_val)
    y_val  = df_val["isFraud"].astype(int)
    fraud_pct = 100 * y_val.mean()

    logger.info(f"  Lignes de validation : {len(df_val):,} | Fraudes : {y_val.sum():,} ({fraud_pct:.3f}%)")

    rf_path   = os.path.join(args.models, "rf_model.pkl")
    lr_path   = os.path.join(args.models, "lr_model.pkl")
    meta_path = os.path.join(args.models, "train_meta.json")

    if not os.path.exists(rf_path) or not os.path.exists(lr_path):
        logger.error(f"Modèles introuvables dans {args.models}. Lancez d'abord ml/train.py.")
        sys.exit(1)

    rf = joblib.load(rf_path)
    lr = joblib.load(lr_path)

    meta = {}
    if os.path.exists(meta_path):
        with open(meta_path, "r", encoding="utf-8") as f:
            meta = json.load(f)

    opt_thresholds = meta.get("optimal_thresholds", {})
    default_th = float(meta.get("default_threshold", 0.9683))
    rf_threshold = args.threshold if args.threshold is not None else float(opt_thresholds.get("random_forest", default_th))
    lr_threshold = args.threshold if args.threshold is not None else float(opt_thresholds.get("logistic_regression", 0.9634))

    results = []
    # 1. Règle heuristique explicable
    results.append(evaluate_heuristic_rule(df_val, y_val))
    # 2. Random Forest (seuil optimal F1-max = 0.9683 par défaut)
    results.append(evaluate_model(rf, X_val, y_val, "Random Forest", rf_threshold))
    # 3. Régression Logistique (seuil optimal F1-max = 0.9634 par défaut)
    results.append(evaluate_model(lr, X_val, y_val, "Logistic Regression", lr_threshold))

    generate_report(results, meta, args.report, len(df_val), fraud_pct)

    logger.info("\n" + "="*60)
    logger.info(f"  🎉 Évaluation terminée avec succès! Rapport disponible dans {args.report}")
    logger.info("="*60)

if __name__ == "__main__":
    main()
