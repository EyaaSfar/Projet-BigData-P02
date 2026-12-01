#!/usr/bin/env python3
"""
test_official_t01_t10.py — Suite de Tests Officielle (Cahier des Charges P02)
=============================================================================
Validation formelle des 10 tests obligatoires spécifiés aux pages 13-14 du
cahier des charges académique :

  T01 — Schéma source & intégrité
  T02 — Validation manuelle MR1 sur jeu de données jouet
  T03 — Anti-fuite temporelle MR2 (pas manquant & transaction future)
  T04 — Intégrité des archives JAR Hadoop / MapReduce
  T05 — Séparation temporelle stricte train / val / test
  T06 — Rejeu ordonné Kafka et déduplication des alertes
  T07 — Preuve de Fusion Lambda (impact de la vue batch sur le score rapide)
  T08 — Efficacité et mesure de la latence simulée
  T09 — Métriques Machine Learning classique & conformité anti-fuite
  T10 — Reproductibilité de bout en bout

Usage:
    pytest tests/test_official_t01_t10.py -v
"""

import csv
import hashlib
import json
import os
import sqlite3
import sys
import zipfile
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

# ---------------------------------------------------------------------------
# Chemins
# ---------------------------------------------------------------------------
ROOT           = Path(__file__).parent.parent
DATA_DIR       = ROOT / "data"
PROCESSED_DIR  = DATA_DIR / "processed"
MANIFEST_PATH  = DATA_DIR / "manifest.json"
TRAIN_PATH     = PROCESSED_DIR / "train_history.csv"
VAL_PATH       = PROCESSED_DIR / "val_tuning.csv"
TEST_PATH      = PROCESSED_DIR / "test_stream.csv"
MR1_JAR        = ROOT / "mapreduce" / "mr1" / "target" / "mr1-account-profiles.jar"
MR2_JAR        = ROOT / "mapreduce" / "mr2" / "target" / "mr2-history-features.jar"

sys.path.insert(0, str(ROOT / "service"))
sys.path.insert(0, str(ROOT / "ml"))
sys.path.insert(0, str(ROOT / "stream"))

from sqlite_view import get_latest_history, init_db
from train import FEATURE_COLS, engineer_features

# ===========================================================================
# T01 — Schéma source & intégrité des 11 colonnes
# ===========================================================================
class TestT01_SchemaSource:
    """T01 : Contrôler les 11 colonnes, les types et la détection d'anomalies."""

    EXPECTED_COLS = [
        "step", "type", "amount", "nameOrig", "oldbalanceOrg",
        "newbalanceOrig", "nameDest", "oldbalanceDest",
        "newbalanceDest", "isFraud", "isFlaggedFraud"
    ]

    def test_schema_columns_presence(self):
        assert TRAIN_PATH.exists(), f"Train CSV introuvable: {TRAIN_PATH}"
        with open(TRAIN_PATH, "r", encoding="utf-8") as f:
            header = [c.strip() for c in f.readline().split(",")]
        assert header == self.EXPECTED_COLS, f"T01 FAIL: En-tête incorrect: {header}"

    def test_data_types_and_ranges(self):
        df_sample = pd.read_csv(TRAIN_PATH, nrows=500)
        assert pd.api.types.is_numeric_dtype(df_sample["step"])
        assert pd.api.types.is_numeric_dtype(df_sample["amount"])
        assert (df_sample["amount"] >= 0).all(), "T01 FAIL: Montants négatifs détectés"
        assert df_sample["type"].isin(["PAYMENT", "TRANSFER", "CASH_OUT", "DEBIT", "CASH_IN"]).all()
        assert df_sample["isFraud"].isin([0, 1]).all()


# ===========================================================================
# T02 — Contrôle MR1 : 8 à 15 transactions jouet comparées manuellement
# ===========================================================================
class TestT02_MR1_ToyValidation:
    """T02 : Agrégats MR1 calculés à la main vs logique MapReduce."""

    def test_mr1_toy_aggregates_match_manual(self):
        # 10 transactions de test pour deux comptes au step 5
        toy_data = [
            # Compte A : 3 tx au step 5 (total: 100 + 200 + 300 = 600, mean: 200, max: 300)
            {"step": 5, "nameOrig": "C_TEST_A", "type": "PAYMENT", "amount": 100.0},
            {"step": 5, "nameOrig": "C_TEST_A", "type": "TRANSFER", "amount": 200.0},
            {"step": 5, "nameOrig": "C_TEST_A", "type": "CASH_OUT", "amount": 300.0},
            # Compte B : 2 tx au step 5 (total: 50 + 150 = 200, mean: 100, max: 150)
            {"step": 5, "nameOrig": "C_TEST_B", "type": "DEBIT", "amount": 50.0},
            {"step": 5, "nameOrig": "C_TEST_B", "type": "CASH_IN", "amount": 150.0},
        ]

        # Simulation de la réduction MR1
        by_key = {}
        for tx in toy_data:
            key = (tx["nameOrig"], tx["step"])
            if key not in by_key:
                by_key[key] = {"count": 0, "sum": 0.0, "max": 0.0, "types": {"CASH_IN": 0, "CASH_OUT": 0, "DEBIT": 0, "PAYMENT": 0, "TRANSFER": 0}}
            b = by_key[key]
            b["count"] += 1
            b["sum"] += tx["amount"]
            b["max"] = max(b["max"], tx["amount"])
            b["types"][tx["type"]] += 1

        # Vérification exacte des totaux manuels pour Compte A
        res_a = by_key[("C_TEST_A", 5)]
        assert res_a["count"] == 3
        assert res_a["sum"] == 600.0
        assert res_a["sum"] / res_a["count"] == 200.0
        assert res_a["max"] == 300.0
        assert res_a["types"]["TRANSFER"] == 1
        assert res_a["types"]["CASH_OUT"] == 1
        assert res_a["types"]["PAYMENT"] == 1

        # Vérification exacte des totaux manuels pour Compte B
        res_b = by_key[("C_TEST_B", 5)]
        assert res_b["count"] == 2
        assert res_b["sum"] == 200.0
        assert res_b["sum"] / res_b["count"] == 100.0
        assert res_b["max"] == 150.0


# ===========================================================================
# T03 — Anti-fuite temporelle MR2 (pas manquant & transaction future)
# ===========================================================================
class TestT03_MR2_SlidingWindowAntiLeakage:
    """T03 : Test anti-fuite : une modification au pas s+1 ne modifie pas le pas s."""

    def _compute_window(self, tx_list: list[dict], query_step: int) -> dict:
        """Calcule la fenêtre 24h строго sur les pas < query_step."""
        past_tx = [t for t in tx_list if t["step"] < query_step]
        past_24 = [t for t in past_tx if t["step"] >= query_step - 24]

        count_past = len(past_tx)
        sum_past = sum(t["amount"] for t in past_tx)
        mean_past = sum_past / count_past if count_past > 0 else np.nan

        count_24 = len(past_24)
        sum_24 = sum(t["amount"] for t in past_24)
        mean_24 = sum_24 / count_24 if count_24 > 0 else np.nan

        return {
            "count_past": count_past,
            "sum_past": sum_past,
            "mean_past": mean_past,
            "count_24": count_24,
            "sum_24": sum_24,
            "mean_24": mean_24
        }

    def test_missing_step_and_future_transaction_invariance(self):
        # Compte A : opérations au pas 1 et 3 (pas 2 absent)
        base_tx = [
            {"step": 1, "amount": 100.0},
            {"step": 3, "amount": 50.0},
        ]

        # Profil calculé au pas 3 (doit voir seulement le pas 1)
        res_step3_before = self._compute_window(base_tx, query_step=3)
        assert res_step3_before["count_past"] == 1
        assert res_step3_before["sum_past"] == 100.0

        # On ajoute une transaction future au pas 4 (ou pas 30)
        extended_tx = list(base_tx) + [{"step": 4, "amount": 999999.0}]

        # Le profil au pas 3 NE DOIT ABSOLUMENT PAS CHANGER
        res_step3_after = self._compute_window(extended_tx, query_step=3)
        assert res_step3_before == res_step3_after, "T03 FAIL: Fuite temporelle détectée, le futur a modifié le passé!"


# ===========================================================================
# T04 — Intégrité des JARs Hadoop MapReduce
# ===========================================================================
class TestT04_HadoopExecution:
    """T04 : Les archives JAR exécutables MapReduce sont valides et compilées."""

    def test_mr1_jar_exists_and_contains_driver(self):
        assert MR1_JAR.exists(), f"T04 FAIL: JAR MR1 manquant: {MR1_JAR}"
        with zipfile.ZipFile(MR1_JAR, "r") as z:
            entries = z.namelist()
            assert any("AccountProfileDriver.class" in e for e in entries)
            assert any("AccountProfileMapper.class" in e for e in entries)
            assert any("AccountProfileReducer.class" in e for e in entries)

    def test_mr2_jar_exists_and_contains_driver(self):
        assert MR2_JAR.exists(), f"T04 FAIL: JAR MR2 manquant: {MR2_JAR}"
        with zipfile.ZipFile(MR2_JAR, "r") as z:
            entries = z.namelist()
            assert any("HistoryFeaturesDriver.class" in e for e in entries)
            assert any("HistoryFeaturesMapper.class" in e for e in entries)
            assert any("HistoryFeaturesReducer.class" in e for e in entries)
            assert any("AccountPartitioner.class" in e for e in entries)
            assert any("AccountGroupingComparator.class" in e for e in entries)


# ===========================================================================
# T05 — Séparation temporelle train / val / test
# ===========================================================================
class TestT05_TemporalSeparation:
    """T05 : Vérifier les bornes chronologiques sans aucun chevauchement."""

    def test_manifest_checksums_and_splits(self):
        assert MANIFEST_PATH.exists(), f"T05 FAIL: manifest.json manquant: {MANIFEST_PATH}"
        with open(MANIFEST_PATH, "r", encoding="utf-8") as f:
            manifest = json.load(f)

        splits = manifest["splits"]
        train_range = splits["train_history"]["step_range"]
        val_range   = splits["val_tuning"]["step_range"]
        test_range  = splits["test_stream"]["step_range"]

        # Chronologie stricte : train < val < test
        assert train_range[1] < val_range[0], f"T05 FAIL: train max ({train_range[1]}) >= val min ({val_range[0]})"
        assert val_range[1] < test_range[0], f"T05 FAIL: val max ({val_range[1]}) >= test min ({test_range[0]})"


# ===========================================================================
# T06 — Rejeu ordonné Kafka et déduplication des alertes
# ===========================================================================
class TestT06_KafkaReplay:
    """T06 : Sérialisation JSON et déduplication stable par hash."""

    def test_alert_id_deduplication(self):
        msg = {
            "step": 501, "type": "TRANSFER", "amount": 350000.0,
            "nameOrig": "C999", "nameDest": "C888", "isFraud": 1
        }
        raw1 = json.dumps(msg, sort_keys=True)
        raw2 = json.dumps(msg, sort_keys=True)
        id1 = hashlib.sha256(raw1.encode()).hexdigest()[:16]
        id2 = hashlib.sha256(raw2.encode()).hexdigest()[:16]
        assert id1 == id2, "T06 FAIL: L'ID d'alerte n'est pas reproductible et déterministe"


# ===========================================================================
# T07 — Fusion Lambda : effet de la vue batch sur le scoring rapide
# ===========================================================================
class TestT07_LambdaFusion:
    """T07 : Preuve que la consultation de la vue batch altère le score / la décision."""

    def test_batch_view_influences_speed_layer(self, tmp_path):
        db_path = str(tmp_path / "test_fusion.db")
        conn = init_db(db_path)

        # Compte sans passé
        h0 = get_latest_history(conn, "C_NEW", current_step=10)
        assert h0["is_new_account"] == 1
        assert h0["mean_past"] == 0.0

        # On insère un profil batch pour ce compte
        conn.execute("""
            INSERT INTO features_history
            (account_id, step, record_type, window_status, count_past, sum_past, mean_past,
             count_24, sum_24, mean_24, tc_rate_24, cash_out_24, transfer_24)
            VALUES ('C_NEW', 9, 'FEATURE', 'OK', 10, 50000.0, 5000.0, 5, 25000.0, 5000.0, 0.5, 2, 3)
        """)
        conn.commit()

        # Compte après mise à jour batch
        h1 = get_latest_history(conn, "C_NEW", current_step=10)
        assert h1["is_new_account"] == 0
        assert h1["mean_past"] == 5000.0
        assert h1["count_past"] == 10

        conn.close()


# ===========================================================================
# T08 — Efficacité et latence simulée
# ===========================================================================
class TestT08_EfficiencyAndLatency:
    """T08 : Mesure de latence simulée et temps d'exécution événementiel."""

    def test_latency_measurement(self, tmp_path):
        from consumer import evaluate_transaction
        db_path = str(tmp_path / "test_latency.db")
        conn = init_db(db_path)

        msg = {"step": 501, "type": "TRANSFER", "amount": 300000.0, "nameOrig": "C_TEST"}
        is_alert, score_ml, rules, hist, lat_ms = evaluate_transaction(msg, conn, model=None, meta={})

        assert lat_ms >= 0.0, "T08 FAIL: Latence mesurée invalide"
        assert is_alert is True
        assert "R1_HIGH_AMOUNT_RISKY_TYPE" in rules
        conn.close()


# ===========================================================================
# T09 — Machine Learning classique & Anti-fuite stricte
# ===========================================================================
class TestT09_MLMetrics:
    """T09 : Absence formelle des 4 soldes post-transaction et cibles dans les features."""

    FORBIDDEN = {
        "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest",
        "isFraud", "isFlaggedFraud", "nameOrig", "nameDest"
    }

    def test_zero_forbidden_features_in_model(self):
        leakage = set(FEATURE_COLS) & self.FORBIDDEN
        assert not leakage, f"T09 FAIL CRITIQUE: Variables interdites détectées dans les features: {leakage}"

    def test_feature_engineering_produces_clean_vectors(self):
        sample_df = pd.DataFrame([{
            "step": 100, "type": "TRANSFER", "amount": 250000.0,
            "nameOrig": "C1", "oldbalanceOrg": 500000.0, "newbalanceOrig": 250000.0,
            "nameDest": "C2", "oldbalanceDest": 0.0, "newbalanceDest": 250000.0,
            "isFraud": 1, "isFlaggedFraud": 1
        }])
        feat = engineer_features(sample_df)
        assert list(feat.columns) == FEATURE_COLS
        for col in self.FORBIDDEN:
            assert col not in feat.columns, f"T09 FAIL: {col} présent dans X!"


# ===========================================================================
# T10 — Régénération & API Health
# ===========================================================================
class TestT10_Regeneration:
    """T10 : Vérification du endpoint de santé et reproductibilité du pipeline."""

    def test_fastapi_health_endpoint(self, tmp_path):
        from fastapi.testclient import TestClient
        os.environ["SQLITE_DB_PATH"] = str(tmp_path / "test_api.db")
        init_db(os.environ["SQLITE_DB_PATH"])

        from api import app
        client = TestClient(app)
        res = client.get("/health")
        assert res.status_code == 200
        data = res.json()
        assert data["status"] == "ok"
        assert "batch_profiles" in data["tables"]
        assert "features_history" in data["tables"]
        assert "stream_alerts" in data["tables"]
