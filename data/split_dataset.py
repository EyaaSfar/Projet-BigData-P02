#!/usr/bin/env python3
"""
split_dataset.py — Découpe chronologique du dataset PaySim
===========================================================
Splits:
  - train_history.csv   : steps 1..400  (~70%)
  - val_tuning.csv      : steps 401..500 (~15%)
  - test_stream.csv     : steps 501..743 (~15%)
  - sample_micro.csv    : 1000 lignes équilibrées (pour tests unitaires)
  - rejected_records.csv: lignes invalides

Génère également data/manifest.json avec checksums SHA256.

Usage:
    python data/split_dataset.py [--raw data/raw/paysim_raw.csv] [--synthetic]
"""

import argparse
import csv
import hashlib
import json
import os
import random
import sys
from datetime import datetime, timezone
from pathlib import Path

# ---------------------------------------------------------------------------
# Colonnes attendues du dataset PaySim
# ---------------------------------------------------------------------------
EXPECTED_COLS = [
    "step", "type", "amount", "nameOrig", "oldbalanceOrg",
    "newbalanceOrig", "nameDest", "oldbalanceDest", "newbalanceDest",
    "isFraud", "isFlaggedFraud"
]

VALID_TYPES = {"PAYMENT", "TRANSFER", "CASH_OUT", "DEBIT", "CASH_IN"}

TRAIN_MAX_STEP = 400
VAL_MAX_STEP   = 500
MICRO_SIZE     = 1000
RANDOM_SEED    = 42

# ---------------------------------------------------------------------------
# Générateur de données synthétiques (si paysim_raw.csv absent)
# ---------------------------------------------------------------------------
def generate_synthetic_data(n_rows: int = 50_000) -> list[dict]:
    """Génère un dataset PaySim synthétique réaliste."""
    random.seed(RANDOM_SEED)
    rows = []
    accounts = [f"C{random.randint(100000, 999999)}" for _ in range(500)]
    merchants = [f"M{random.randint(100000, 999999)}" for _ in range(200)]

    for i in range(n_rows):
        step = random.randint(1, 743)
        tx_type = random.choices(
            ["PAYMENT", "TRANSFER", "CASH_OUT", "DEBIT", "CASH_IN"],
            weights=[35, 20, 25, 10, 10]
        )[0]
        amount = round(random.lognormvariate(7, 2), 2)
        orig = random.choice(accounts)
        old_orig = round(random.uniform(0, 500_000), 2)
        new_orig = max(0.0, round(old_orig - amount, 2))

        # Fraude: principalement TRANSFER et CASH_OUT avec vidage de compte
        is_fraud = 0
        if tx_type in ("TRANSFER", "CASH_OUT") and amount > 200_000:
            is_fraud = 1 if random.random() < 0.08 else 0

        if tx_type in ("TRANSFER", "CASH_OUT") and is_fraud:
            dest = random.choice(accounts)
            old_dest = round(random.uniform(0, 100_000), 2)
            new_dest = round(old_dest + amount, 2)
        else:
            dest = random.choice(merchants) if tx_type == "PAYMENT" else random.choice(accounts)
            old_dest = round(random.uniform(0, 500_000), 2)
            new_dest = round(old_dest + amount, 2) if tx_type in ("TRANSFER", "CASH_IN") else old_dest

        rows.append({
            "step": step,
            "type": tx_type,
            "amount": amount,
            "nameOrig": orig,
            "oldbalanceOrg": old_orig,
            "newbalanceOrig": new_orig,
            "nameDest": dest,
            "oldbalanceDest": old_dest,
            "newbalanceDest": new_dest,
            "isFraud": is_fraud,
            "isFlaggedFraud": 1 if is_fraud and amount > 200_000 else 0
        })

    # Trier par step pour la cohérence chronologique
    rows.sort(key=lambda r: r["step"])
    return rows

# ---------------------------------------------------------------------------
# Validation d'une ligne
# ---------------------------------------------------------------------------
def validate_row(row: dict, line_num: int) -> tuple[bool, str]:
    """Retourne (valide, raison_rejet)."""
    try:
        step = int(row.get("step", ""))
        if step < 1:
            return False, f"step invalide: {step}"
    except (ValueError, TypeError):
        return False, f"step non numérique: {row.get('step')}"

    if row.get("type", "") not in VALID_TYPES:
        return False, f"type invalide: {row.get('type')}"

    try:
        amount = float(row.get("amount", ""))
        if amount < 0:
            return False, f"montant négatif: {amount}"
    except (ValueError, TypeError):
        return False, f"montant non numérique: {row.get('amount')}"

    if not row.get("nameOrig", "").startswith(("C", "M")):
        return False, f"nameOrig invalide: {row.get('nameOrig')}"

    try:
        fraud = int(row.get("isFraud", ""))
        if fraud not in (0, 1):
            return False, f"isFraud invalide: {fraud}"
    except (ValueError, TypeError):
        return False, f"isFraud non numérique: {row.get('isFraud')}"

    return True, ""

# ---------------------------------------------------------------------------
# SHA-256 d'un fichier
# ---------------------------------------------------------------------------
def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()

# ---------------------------------------------------------------------------
# Écriture CSV
# ---------------------------------------------------------------------------
def write_csv(rows: list[dict], path: str, fieldnames: list[str]):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    print(f"  ✓ {path} ({len(rows)} lignes)")

# ---------------------------------------------------------------------------
# Point d'entrée principal
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="PaySim Dataset Splitter")
    parser.add_argument("--raw", default="data/raw/paysim_raw.csv", help="Chemin vers paysim_raw.csv")
    parser.add_argument("--synthetic", action="store_true", help="Générer des données synthétiques")
    parser.add_argument("--n-synthetic", type=int, default=50_000, help="Nb lignes synthétiques")
    args = parser.parse_args()

    raw_path = args.raw
    processed_dir = "data/processed"
    os.makedirs(processed_dir, exist_ok=True)
    os.makedirs("data/raw", exist_ok=True)

    # ---- Chargement des données ----
    all_rows = []
    rejected = []

    if args.synthetic or not os.path.exists(raw_path):
        print("⚠  Fichier PaySim non trouvé → génération de données synthétiques...")
        raw_rows = generate_synthetic_data(args.n_synthetic)
        fieldnames = EXPECTED_COLS
        # Écriture du CSV synthétique
        write_csv(raw_rows, raw_path, fieldnames)
    else:
        print(f"📂 Lecture de {raw_path}...")
        with open(raw_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            fieldnames = reader.fieldnames or EXPECTED_COLS
            for i, row in enumerate(reader, start=2):
                valid, reason = validate_row(row, i)
                if valid:
                    all_rows.append(row)
                else:
                    row["_rejection_reason"] = reason
                    row["_line_number"] = i
                    rejected.append(row)

        raw_rows = all_rows
        print(f"  Total lues : {len(all_rows) + len(rejected)}")
        print(f"  Valides    : {len(all_rows)}")
        print(f"  Rejetées   : {len(rejected)}")

    # ---- Validation et rejet sur les données synthétiques aussi ----
    valid_rows = []
    for i, row in enumerate(raw_rows, start=1):
        valid, reason = validate_row(row, i)
        if valid:
            valid_rows.append(row)
        else:
            row_copy = dict(row)
            row_copy["_rejection_reason"] = reason
            row_copy["_line_number"] = i
            rejected.append(row_copy)

    # ---- Tri chronologique ----
    valid_rows.sort(key=lambda r: int(r["step"]))

    # ---- Splits ----
    print("\n📊 Découpage chronologique...")
    train = [r for r in valid_rows if int(r["step"]) <= TRAIN_MAX_STEP]
    val   = [r for r in valid_rows if TRAIN_MAX_STEP < int(r["step"]) <= VAL_MAX_STEP]
    test  = [r for r in valid_rows if int(r["step"]) > VAL_MAX_STEP]

    # ---- Micro sample (équilibré) ----
    frauds   = [r for r in train if int(r["isFraud"]) == 1]
    normals  = [r for r in train if int(r["isFraud"]) == 0]
    random.seed(RANDOM_SEED)
    n_fraud_micro  = min(len(frauds), MICRO_SIZE // 2)
    n_normal_micro = min(len(normals), MICRO_SIZE - n_fraud_micro)
    micro = (random.sample(frauds, n_fraud_micro) +
             random.sample(normals, n_normal_micro))
    random.shuffle(micro)

    # ---- Écriture ----
    print("\n💾 Écriture des splits...")
    write_csv(train,   f"{processed_dir}/train_history.csv",   fieldnames)
    write_csv(val,     f"{processed_dir}/val_tuning.csv",       fieldnames)
    write_csv(test,    f"{processed_dir}/test_stream.csv",      fieldnames)
    write_csv(micro,   f"{processed_dir}/sample_micro.csv",     fieldnames)

    rej_fields = list(fieldnames) + ["_rejection_reason", "_line_number"]
    write_csv(rejected, f"{processed_dir}/rejected_records.csv", rej_fields)

    # ---- Manifest ----
    print("\n📋 Génération du manifest...")
    manifest = {
        "project": "Projet-BigData-P02",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source": raw_path,
        "synthetic": args.synthetic or not os.path.exists(args.raw),
        "splits": {
            "train_history": {
                "path": f"{processed_dir}/train_history.csv",
                "rows": len(train),
                "step_range": [min(int(r["step"]) for r in train) if train else 0,
                               max(int(r["step"]) for r in train) if train else 0],
                "fraud_count": sum(int(r["isFraud"]) for r in train),
                "sha256": sha256_file(f"{processed_dir}/train_history.csv")
            },
            "val_tuning": {
                "path": f"{processed_dir}/val_tuning.csv",
                "rows": len(val),
                "step_range": [min(int(r["step"]) for r in val) if val else 0,
                               max(int(r["step"]) for r in val) if val else 0],
                "fraud_count": sum(int(r["isFraud"]) for r in val),
                "sha256": sha256_file(f"{processed_dir}/val_tuning.csv")
            },
            "test_stream": {
                "path": f"{processed_dir}/test_stream.csv",
                "rows": len(test),
                "step_range": [min(int(r["step"]) for r in test) if test else 0,
                               max(int(r["step"]) for r in test) if test else 0],
                "fraud_count": sum(int(r["isFraud"]) for r in test),
                "sha256": sha256_file(f"{processed_dir}/test_stream.csv")
            },
            "sample_micro": {
                "path": f"{processed_dir}/sample_micro.csv",
                "rows": len(micro),
                "fraud_count": sum(int(r["isFraud"]) for r in micro),
                "sha256": sha256_file(f"{processed_dir}/sample_micro.csv")
            },
            "rejected_records": {
                "path": f"{processed_dir}/rejected_records.csv",
                "rows": len(rejected),
                "sha256": sha256_file(f"{processed_dir}/rejected_records.csv")
            }
        },
        "totals": {
            "valid_rows": len(valid_rows),
            "rejected_rows": len(rejected),
            "total_fraud": sum(int(r["isFraud"]) for r in valid_rows),
            "fraud_rate_pct": round(
                100 * sum(int(r["isFraud"]) for r in valid_rows) / max(len(valid_rows), 1), 4
            )
        }
    }

    with open("data/manifest.json", "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, ensure_ascii=False)

    print(f"  ✓ data/manifest.json")
    print(f"\n{'='*55}")
    print(f"  Train  : {len(train):>7,} lignes  (steps 1–{TRAIN_MAX_STEP})")
    print(f"  Val    : {len(val):>7,} lignes  (steps {TRAIN_MAX_STEP+1}–{VAL_MAX_STEP})")
    print(f"  Test   : {len(test):>7,} lignes  (steps {VAL_MAX_STEP+1}+)")
    print(f"  Micro  : {len(micro):>7,} lignes  (équilibré)")
    print(f"  Rejetés: {len(rejected):>7,} lignes")
    print(f"  Fraudes: {manifest['totals']['fraud_rate_pct']}%")
    print(f"{'='*55}")
    print("\n✅ Splitting terminé avec succès!")

if __name__ == "__main__":
    main()
