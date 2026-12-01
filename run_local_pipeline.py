#!/usr/bin/env python3
"""
run_local_pipeline.py — Exécution locale du pipeline complet
==============================================================
Vérifie et exécute localement toutes les étapes (Splits, SQLite, ML, Tests).

Usage:
    python run_local_pipeline.py [--use-existing] [--skip-ml] [--skip-tests]
"""

import argparse
import os
import subprocess
import sys

def run(cmd, desc):
    print(f"\n{'='*60}")
    print(f"  ▶ {desc}")
    print(f"{'='*60}")
    result = subprocess.run(cmd, shell=True)
    if result.returncode != 0:
        print(f"  ❌ Erreur lors de: {desc}")
        sys.exit(result.returncode)
    print(f"  ✅ Succès: {desc}")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--use-existing", action="store_true", default=True,
                        help="Utiliser les splits existants dans data/processed sans régénérer")
    parser.add_argument("--synthetic",   action="store_true", default=False,
                        help="Régénérer des données synthétiques")
    parser.add_argument("--n",            type=int, default=50_000)
    parser.add_argument("--sample-size",  type=int, default=100_000)
    parser.add_argument("--skip-ml",      action="store_true")
    parser.add_argument("--skip-tests",   action="store_true")
    args = parser.parse_args()

    # 1. Vérification ou régénération des données
    train_exists = os.path.exists("data/processed/train_history.csv")
    if not args.use_existing or not train_exists or args.synthetic:
        if args.synthetic:
            run(f"python data/split_dataset.py --synthetic --n-synthetic {args.n}",
                "Étape 1: Génération + Splitting synthétique")
        else:
            run("python data/clean_dataset.py --raw data/raw/paysim_raw.csv",
                "Étape 1a: Nettoyage et audit qualité")
            run("python data/split_dataset.py --raw data/processed/paysim_clean.csv",
                "Étape 1b: Splitting chronologique")
    else:
        print("\n  ℹ️ Données existantes détectées dans data/processed/ (étape 1 sautée)")

    # 2. Vue SQLite
    run("python service/sqlite_view.py --db data/fraud_view.db",
        "Étape 2: Initialisation de la Vue SQLite (Serving Layer)")

    # 3. Machine Learning classique
    if not args.skip_ml:
        run(f"python ml/train.py --cv-folds 3 --sample-size {args.sample_size}",
            "Étape 3a: Entraînement Random Forest & Régression Logistique")
        run("python ml/evaluate.py --report docs/ml_report.md",
            "Étape 3b: Évaluation comparative et génération du rapport ML")

    # 4. Tests unitaires et d'intégration
    if not args.skip_tests:
        run("pytest tests/test_official_t01_t10.py -v",
            "Étape 4a: Tests officiels T01 à T10 du cahier des charges")
        run("pytest tests/test_anti_leakage.py -v",
            "Étape 4b: Tests de non-régression et intégrité")

    print(f"\n{'='*60}")
    print(f"  🎉 Pipeline validé avec succès!")
    print(f"  Documentation & Rapport : docs/ml_report.md")
    print(f"  Pour démarrer l'API : uvicorn service.api:app --port 8000")
    print(f"{'='*60}")

if __name__ == "__main__":
    main()
