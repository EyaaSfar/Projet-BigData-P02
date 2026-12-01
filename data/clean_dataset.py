#!/usr/bin/env python3
"""
clean_dataset.py — Nettoyage et Audit Qualité du Dataset PaySim
================================================================
À exécuter AVANT split_dataset.py.

Pipeline :
  data/raw/paysim_raw.csv
       │
       ▼
  clean_dataset.py   ← CE SCRIPT
       │
       ├── data/processed/paysim_clean.csv      (lignes valides)
       └── data/processed/rejected_records.csv  (quarantaine)
       └── data/manifest.json                   (rapport d'audit)

Usage:
    python data/clean_dataset.py
    python data/clean_dataset.py --raw data/raw/paysim_raw.csv
"""

import argparse
import json
import os
from datetime import datetime, timezone

import pandas as pd

# ─────────────────────────────────────────────────────────────
# 1. Liste stricte des 11 colonnes officielles PaySim
# ─────────────────────────────────────────────────────────────
EXPECTED_COLUMNS = [
    'step', 'type', 'amount', 'nameOrig', 'oldbalanceOrg',
    'newbalanceOrig', 'nameDest', 'oldbalanceDest', 'newbalanceDest',
    'isFraud', 'isFlaggedFraud'
]

# ─────────────────────────────────────────────────────────────
# Argument CLI
# ─────────────────────────────────────────────────────────────
parser = argparse.ArgumentParser(description="PaySim Data Cleaning")
parser.add_argument(
    "--raw",
    default="data/raw/paysim_raw.csv",
    help="Chemin vers le fichier CSV brut PaySim"
)
args = parser.parse_args()

RAW_PATH      = args.raw
PROCESSED_DIR = "data/processed"
CLEAN_PATH    = os.path.join(PROCESSED_DIR, "paysim_clean.csv")
REJECTED_PATH = os.path.join(PROCESSED_DIR, "rejected_records.csv")
MANIFEST_PATH = "data/manifest.json"

os.makedirs(PROCESSED_DIR, exist_ok=True)

# ─────────────────────────────────────────────────────────────
# Chargement du dataset brut
# ─────────────────────────────────────────────────────────────
print(f"Chargement du dataset brut : {RAW_PATH} ...")
if not os.path.exists(RAW_PATH):
    raise FileNotFoundError(
        f"Fichier introuvable : {RAW_PATH}\n"
        "Téléchargez paysim_raw.csv depuis Kaggle et placez-le dans data/raw/"
    )

df = pd.read_csv(RAW_PATH)

# ─────────────────────────────────────────────────────────────
# CONTRÔLE 1 : Vérification de l'en-tête (11 colonnes)
# ─────────────────────────────────────────────────────────────
actual_columns = list(df.columns)
if actual_columns != EXPECTED_COLUMNS:
    raise ValueError(
        f"Erreur d'en-tête !\n"
        f"  Attendu : {EXPECTED_COLUMNS}\n"
        f"  Reçu    : {actual_columns}"
    )
print("✓ Contrôle 1 réussi : Les 11 colonnes officielles sont bien présentes.")

# ─────────────────────────────────────────────────────────────
# INITIALISATION DU MASQUE DE REJET
# ─────────────────────────────────────────────────────────────
df['rejection_reason'] = None

# ─────────────────────────────────────────────────────────────
# CONTRÔLE 2 : Identifiants manquants (nameOrig ou nameDest vides)
# ─────────────────────────────────────────────────────────────
mask_missing_ids = (
    df['nameOrig'].isna() | df['nameDest'].isna() |
    (df['nameOrig'] == "") | (df['nameDest'] == "")
)
df.loc[mask_missing_ids & df['rejection_reason'].isna(), 'rejection_reason'] = "MISSING_IDENTIFIER"

# ─────────────────────────────────────────────────────────────
# CONTRÔLE 3 : Montants négatifs ou invalides
# ─────────────────────────────────────────────────────────────
mask_negative_amount = df['amount'] < 0
df.loc[mask_negative_amount & df['rejection_reason'].isna(), 'rejection_reason'] = "NEGATIVE_AMOUNT"

# ─────────────────────────────────────────────────────────────
# CONTRÔLE 4 : Montants nuls (amount == 0)
# Note : Dans PaySim, certaines fraudes ont un montant nul.
# Selon la politique du projet, on les trace spécifiquement.
# ─────────────────────────────────────────────────────────────
mask_zero_amount = df['amount'] == 0
df.loc[mask_zero_amount & df['rejection_reason'].isna(), 'rejection_reason'] = "ZERO_AMOUNT"

# ─────────────────────────────────────────────────────────────
# CONTRÔLE 5 : Doublons stricts
# ─────────────────────────────────────────────────────────────
mask_duplicates = df.duplicated(subset=EXPECTED_COLUMNS, keep='first')
df.loc[mask_duplicates & df['rejection_reason'].isna(), 'rejection_reason'] = "DUPLICATE_ROW"

# ─────────────────────────────────────────────────────────────
# SÉPARATION : LIGNES VALIDES vs LIGNES REJETÉES
# ─────────────────────────────────────────────────────────────
df_rejected = df[df['rejection_reason'].notna()].copy()
df_valid    = df[df['rejection_reason'].isna()].drop(columns=['rejection_reason']).copy()

rejection_summary = df_rejected['rejection_reason'].value_counts().to_dict()

print("\n--- RÉSULTATS DE L'AUDIT QUALITÉ ---")
print(f"Total lignes analysées : {len(df):,}")
print(f"Lignes valides         : {len(df_valid):,}")
print(f"Lignes rejetées        : {len(df_rejected):,}")
print("Détail des motifs de rejet :")
for reason, count in rejection_summary.items():
    print(f"  * {reason} : {count} ligne(s)")

# ─────────────────────────────────────────────────────────────
# SAUVEGARDE DES DONNÉES NETTOYÉES
# ─────────────────────────────────────────────────────────────
df_valid.to_csv(CLEAN_PATH, index=False)
print(f"\n✓ Données nettoyées sauvegardées : {CLEAN_PATH}")

# ─────────────────────────────────────────────────────────────
# SAUVEGARDE DE LA QUARANTAINE
# ─────────────────────────────────────────────────────────────
if len(df_rejected) > 0:
    df_rejected.to_csv(REJECTED_PATH, index=False)
    print(f"✓ Fichier de quarantaine sauvegardé : {REJECTED_PATH}")
else:
    print("✓ Aucune ligne anormale détectée dans ce dataset PaySim brut.")

# ─────────────────────────────────────────────────────────────
# MISE À JOUR DU MANIFEST D'AUDIT
# ─────────────────────────────────────────────────────────────
manifest_entry = {
    "cleaning": {
        "executed_at":     datetime.now(timezone.utc).isoformat(),
        "source_file":     RAW_PATH,
        "total_rows":      int(len(df)),
        "valid_rows":      int(len(df_valid)),
        "rejected_rows":   int(len(df_rejected)),
        "rejection_summary": {k: int(v) for k, v in rejection_summary.items()},
        "clean_output":    CLEAN_PATH,
        "rejected_output": REJECTED_PATH,
        "fraud_count":     int(df_valid['isFraud'].sum()),
        "fraud_rate_pct":  round(100 * df_valid['isFraud'].mean(), 4)
    }
}

# Fusionner avec le manifest existant s'il existe déjà
existing_manifest = {}
if os.path.exists(MANIFEST_PATH):
    with open(MANIFEST_PATH, "r", encoding="utf-8") as f:
        existing_manifest = json.load(f)

existing_manifest.update(manifest_entry)

with open(MANIFEST_PATH, "w", encoding="utf-8") as f:
    json.dump(existing_manifest, f, indent=2, ensure_ascii=False)

print(f"✓ Manifest mis à jour : {MANIFEST_PATH}")
print(f"\n{'='*50}")
print(f"  ✅ Nettoyage terminé !")
print(f"  Prochaine étape :")
print(f"    python data/split_dataset.py --raw {CLEAN_PATH}")
print(f"{'='*50}")
