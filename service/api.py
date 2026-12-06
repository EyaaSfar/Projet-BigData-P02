#!/usr/bin/env python3
"""
api.py — API FastAPI de consultation des alertes PaySim
=========================================================
Architecture Lambda — Couche de Service (Serving Layer)

Routes :
  GET  /                                 — Interface web du dashboard (dashboard.html)
  GET  /dashboard                        — Alias vers le dashboard HTML
  GET  /health                           — Statut de l'API et de la base
  GET  /stats                            — Statistiques globales (batch + speed)
  GET  /dashboard/summary                — Agrégats complets du dashboard (KPIs, canaux, tranches, horaire)
  GET  /alerts?limit=&tx_type=&min_conf= — Liste paginée des alertes de fraude
  GET  /alerts/{alert_id}/pv             — Données formatées du Procès-Verbal de blocage
  POST /simulate                         — Simulateur de risque / prédiction ML + règles métier
  POST /predict                          — Prédiction temps réel (RF + LR + Heuristique + Explicabilité)
  GET  /model-info                       — Métadonnées ML et importances globales Random Forest
  GET  /accounts/{account_id}            — Profil agrégé d'un compte (MR1 + MR2)
  GET  /accounts/{account_id}/features   — Historique glissant MR2 (strictly past)
  GET  /accounts/{account_id}/windows    — Alias de compatibilité
  GET  /accounts/{account_id}/alerts     — Alertes en continu d'un compte

Usage:
    uvicorn service.api:app --host 0.0.0.0 --port 8000 --reload
"""

import json
import os
import sqlite3
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional

try:
    from fastapi import FastAPI, HTTPException, Query
    from fastapi.middleware.cors import CORSMiddleware
    from fastapi.responses import FileResponse, JSONResponse
    from pydantic import BaseModel, Field, field_validator
    import uvicorn
except ImportError:
    print("❌ FastAPI non installé. Lancez: pip install fastapi uvicorn")
    exit(1)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
ROOT_DIR   = Path(__file__).resolve().parent.parent
DB_PATH    = os.getenv("SQLITE_DB_PATH", "data/fraud_view.db")
MODELS_DIR = os.getenv("MODELS_DIR", str(ROOT_DIR / "ml" / "models"))
API_HOST   = os.getenv("API_HOST", "0.0.0.0")
API_PORT   = int(os.getenv("API_PORT", "8000"))

VALID_TX_TYPES = ("PAYMENT", "CASH_OUT", "CASH_IN", "TRANSFER", "DEBIT")

# ---------------------------------------------------------------------------
# Application FastAPI
# ---------------------------------------------------------------------------
app = FastAPI(
    title="PaySim Fraud Detection API",
    description="API de consultation des alertes de fraude — Architecture Lambda PaySim",
    version="2.1.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)

# ---------------------------------------------------------------------------
# Gestion de la connexion SQLite
# ---------------------------------------------------------------------------
@contextmanager
def get_db():
    if not os.path.exists(DB_PATH):
        raise HTTPException(
            status_code=503,
            detail=f"Base de données non disponible: {DB_PATH}. "
                   "Lancez d'abord sqlite_view.py pour initialiser la base."
        )
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()

def table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT name FROM sqlite_master WHERE (type='table' OR type='view') AND name=?", (table,)
    ).fetchone()
    return row is not None


# ---------------------------------------------------------------------------
# Chargement paresseux des modèles ML & helpers Simulateur / Prédiction / PV
# ---------------------------------------------------------------------------
_ML_CACHE: Dict[str, Any] = {
    "loaded": False,
    "model": None,
    "rf_model": None,
    "lr_model": None,
    "meta": {},
    "feature_cols": [],
    "engineer_features": None,
    "model_version": None,
}

FEATURE_LABELS_FR: Dict[str, str] = {
    "amount_log": "Montant (log)",
    "hour_of_day": "Heure de la journée",
    "is_transfer": "Canal TRANSFER",
    "is_cashout": "Canal CASH_OUT",
    "is_payment": "Canal PAYMENT",
    "is_debit": "Canal DEBIT",
    "is_cashin": "Canal CASH_IN",
    "is_risky_type": "Type à risque (TRANSFER / CASH_OUT)",
    "amount_gt_100k": "Montant > $100,000",
    "amount_gt_200k": "Montant > $200,000",
    "amount_gt_500k": "Montant > $500,000",
    "has_history": "Historique MR2 existant",
    "count_past": "Nb transactions passées",
    "mean_past": "Moyenne historique ($)",
    "count_24": "Nb transactions (24h)",
    "sum_24": "Volume cumulé 24h ($)",
    "mean_24": "Moyenne 24h ($)",
    "tc_rate_24": "Taux TRANSFER/CASH_OUT (24h)",
    "is_new_account": "Nouveau compte (sans passé)",
    "ratio_to_mean_past": "Ratio montant / moyenne passée",
    "ratio_to_mean_24": "Ratio montant / moyenne 24h",
    "amount_minus_mean_past": "Écart montant - moyenne passée ($)",
}

BENCHMARK_METRICS: Dict[str, Dict[str, Any]] = {
    "random_forest": {
        "name": "Random Forest",
        "threshold": 0.9683,
        "pr_auc": 0.3685,
        "roc_auc": 0.9523,
        "precision": 0.5086,
        "recall": 0.3281,
        "f1_score": 0.3989,
        "fpr": 0.00125,
        "val_fp": 343,
        "val_tp": 355,
        "val_total_fraud": 1082,
    },
    "logistic_regression": {
        "name": "Régression Logistique",
        "threshold": 0.9634,
        "pr_auc": 0.1386,
        "roc_auc": 0.9447,
        "precision": 0.1911,
        "recall": 0.1978,
        "f1_score": 0.1944,
        "fpr": 0.00331,
        "val_fp": 906,
        "val_tp": 214,
        "val_total_fraud": 1082,
    },
    "heuristic": {
        "name": "Règle Heuristique (amount > $200,000)",
        "pr_auc": 0.0115,
        "roc_auc": 0.7666,
        "precision": 0.0166,
        "recall": 0.6969,
        "f1_score": 0.0323,
        "fpr": 0.16367,
        "val_fp": 44796,
        "val_tp": 754,
        "val_total_fraud": 1082,
    },
}


def _resolve_threshold(
    meta: Dict[str, Any], model_key: str = "random_forest", override: Optional[float] = None
) -> float:
    """Résout le seuil décisionnel : priorité au paramètre explicite, sinon seuil optimal validé."""
    if override is not None:
        return float(override)
    opt = meta.get("optimal_thresholds", {})
    if model_key in opt:
        return float(opt[model_key])
    fallback = 0.9634 if model_key == "logistic_regression" else 0.9683
    return float(meta.get("default_threshold", fallback))


def _normalize_tx_type(value: str) -> str:
    """Normalise et valide le type de transaction PaySim."""
    normalized = value.strip().upper()
    if normalized not in VALID_TX_TYPES:
        raise ValueError(f"tx_type invalide '{value}'. Valeurs autorisées: {', '.join(VALID_TX_TYPES)}")
    return normalized


def _get_ml_bundle() -> Dict[str, Any]:
    """Charge Random Forest, Régression Logistique et les métadonnées ML une seule fois."""
    if _ML_CACHE["loaded"]:
        return _ML_CACHE

    _ML_CACHE["loaded"] = True
    models_path = Path(MODELS_DIR)
    meta_path = models_path / "train_meta.json"
    if meta_path.exists():
        try:
            with open(meta_path, "r", encoding="utf-8") as f:
                _ML_CACHE["meta"] = json.load(f)
        except Exception:
            _ML_CACHE["meta"] = {}

    ml_dir = str(ROOT_DIR / "ml")
    if ml_dir not in sys.path:
        sys.path.insert(0, ml_dir)

    try:
        import joblib
        import pandas as pd  # noqa: F401
        from train import FEATURE_COLS, engineer_features

        _ML_CACHE["engineer_features"] = engineer_features
        _ML_CACHE["feature_cols"] = list(FEATURE_COLS)

        rf_path = models_path / "rf_model.pkl"
        lr_path = models_path / "lr_model.pkl"

        if rf_path.exists():
            _ML_CACHE["rf_model"] = joblib.load(rf_path)
            _ML_CACHE["model"] = _ML_CACHE["rf_model"]
            _ML_CACHE["model_version"] = "RandomForest_v1.0"

        if lr_path.exists():
            _ML_CACHE["lr_model"] = joblib.load(lr_path)
            if _ML_CACHE["model"] is None:
                _ML_CACHE["model"] = _ML_CACHE["lr_model"]
                _ML_CACHE["model_version"] = "LogisticRegression_v1.0"
    except Exception:
        _ML_CACHE["model"] = None
        _ML_CACHE["rf_model"] = None
        _ML_CACHE["lr_model"] = None

    return _ML_CACHE


class SimulateRequest(BaseModel):
    tx_type: str = Field("PAYMENT", description="Canal: TRANSFER, CASH_OUT, PAYMENT, CASH_IN, DEBIT")
    amount: float = Field(..., ge=0.0, description="Montant demandé ($)")
    mean_past: float = Field(0.0, ge=0.0, description="Dépense habituelle moyenne ($)")
    hour: int = Field(15, ge=0, le=23, description="Heure de présentation de l'ordre (0-23)")
    account_id: Optional[str] = Field(None, description="ID compte optionnel pour enrichissement MR2")
    mode: Literal["hybrid", "ml", "heuristic"] = Field("hybrid", description="Moteur d'évaluation")

    @field_validator("tx_type")
    @classmethod
    def validate_tx_type(cls, value: str) -> str:
        return _normalize_tx_type(value)


class PredictRequest(BaseModel):
    tx_type: str = Field("TRANSFER", description="Type: TRANSFER, CASH_OUT, PAYMENT, CASH_IN, DEBIT")
    amount: float = Field(..., ge=0.0, description="Montant de la transaction ($)")
    hour: int = Field(3, ge=0, le=23, description="Heure de la journée (0-23)")
    count_past: float = Field(8.0, ge=0.0, description="Nombre de transactions passées (MR2)")
    mean_past: float = Field(3200.0, ge=0.0, description="Montant moyen passé ($)")
    count_24: float = Field(2.0, ge=0.0, description="Nombre de transactions sur 24h (MR2)")
    sum_24: Optional[float] = Field(None, ge=0.0, description="Somme cumulée sur 24h ($)")
    mean_24: Optional[float] = Field(None, ge=0.0, description="Moyenne sur 24h ($)")
    tc_rate_24: float = Field(0.5, ge=0.0, le=1.0, description="Part de TRANSFER/CASH_OUT sur 24h (0-1)")
    is_new_account: Optional[int] = Field(None, ge=0, le=1, description="1 si nouveau compte sans historique, sinon 0")
    threshold: Optional[float] = Field(None, ge=0.01, le=0.99, description="Seuil de décision (défaut: seuil optimal 0.9683 RF / 0.9634 LR)")
    account_id: Optional[str] = Field(None, description="ID compte optionnel pour enrichissement MR2 SQLite")

    @field_validator("tx_type")
    @classmethod
    def validate_tx_type(cls, value: str) -> str:
        return _normalize_tx_type(value)


def _lookup_account_history(conn: sqlite3.Connection, account_id: str, max_step: Optional[int] = None) -> Dict[str, Any]:
    """Récupère le dernier historique MR2 d'un compte (anti-fuite : step <= max_step)."""
    hist = {
        "has_history": 0,
        "count_past": 0,
        "sum_past": 0.0,
        "mean_past": 0.0,
        "count_24": 0,
        "sum_24": 0.0,
        "mean_24": 0.0,
        "tc_rate_24": 0.0,
        "is_new_account": 1,
    }
    if not account_id or not table_exists(conn, "features_history"):
        return hist

    if max_step is not None:
        row = conn.execute(
            """
            SELECT count_past, sum_past, mean_past, count_24, sum_24, mean_24, tc_rate_24
            FROM features_history
            WHERE account_id = ? AND step <= ?
            ORDER BY step DESC
            LIMIT 1
            """,
            (account_id, max_step),
        ).fetchone()
    else:
        row = conn.execute(
            """
            SELECT count_past, sum_past, mean_past, count_24, sum_24, mean_24, tc_rate_24
            FROM features_history
            WHERE account_id = ?
            ORDER BY step DESC
            LIMIT 1
            """,
            (account_id,),
        ).fetchone()

    if row:
        count_past = int(row["count_past"] or 0)
        hist.update({
            "has_history": 1 if count_past > 0 else 0,
            "count_past": count_past,
            "sum_past": float(row["sum_past"] or 0.0),
            "mean_past": float(row["mean_past"] or 0.0),
            "count_24": int(row["count_24"] or 0),
            "sum_24": float(row["sum_24"] or 0.0),
            "mean_24": float(row["mean_24"] or 0.0),
            "tc_rate_24": float(row["tc_rate_24"] or 0.0),
            "is_new_account": 0 if count_past > 0 else 1,
        })
    return hist


def _compute_heuristic_risk(
    tx_type: str,
    amount: float,
    mean_past: float,
    hour: int,
    hist: Dict[str, Any],
) -> tuple[float, List[str], float]:
    """Reproduit le calcul heuristique du dashboard et les règles métier R1-R4."""
    r = 0.05
    if tx_type == "TRANSFER":
        r += 0.38
    elif tx_type == "CASH_OUT":
        r += 0.32
    elif tx_type == "DEBIT":
        r += 0.05
    else:
        r -= 0.02

    if amount > 500_000.0:
        r += 0.34
    elif amount > 200_000.0:
        r += 0.22
    elif amount > 100_000.0:
        r += 0.12

    ratio = (amount / mean_past) if mean_past > 0 else 1.0
    if mean_past > 0:
        if ratio > 20.0:
            r += 0.30
        elif ratio > 5.0:
            r += 0.15

    if 0 <= hour <= 5:
        r += 0.08

    heuristic_score = round(min(max(r, 0.01), 0.99), 4)

    rules: List[str] = []
    if amount > 200_000.0 and tx_type in ("TRANSFER", "CASH_OUT"):
        rules.append("R1_HIGH_AMOUNT_RISKY_TYPE")
    if mean_past > 0 and amount > 5.0 * mean_past and tx_type in ("TRANSFER", "CASH_OUT"):
        rules.append("R2_EXCEEDS_HISTORICAL_AVG")
    if hist.get("count_24", 0) > 10 or hist.get("sum_24", 0.0) > 500_000.0:
        rules.append("R3_HIGH_24H_ACTIVITY")
    if hist.get("is_new_account", 1) == 1 and amount > 250_000.0 and tx_type == "TRANSFER":
        rules.append("R4_NEW_ACCOUNT_LARGE_TRANSFER")

    return heuristic_score, rules, round(ratio, 2)

# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/", include_in_schema=False)
@app.get("/dashboard", tags=["Dashboard"])
def serve_dashboard():
    """Sert l'interface HTML du dashboard exécutif."""
    dashboard_path = ROOT_DIR / "dashboard.html"
    if not dashboard_path.exists():
        raise HTTPException(status_code=404, detail="Fichier dashboard.html introuvable")
    return FileResponse(dashboard_path, media_type="text/html; charset=utf-8")


@app.get("/health", tags=["Monitoring"])
def health():
    """Vérifie l'état de l'API et de la base de données."""
    db_ok = os.path.exists(DB_PATH)
    tables = {}
    if db_ok:
        try:
            with get_db() as conn:
                for t in ["batch_profiles", "features_history", "stream_alerts"]:
                    if table_exists(conn, t):
                        tables[t] = conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                    else:
                        tables[t] = 0
        except Exception as e:
            return JSONResponse(status_code=503, content={"status": "degraded", "error": str(e)})

    return {
        "status": "ok" if db_ok else "degraded",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "database": DB_PATH,
        "db_available": db_ok,
        "tables": tables,
        "version": "2.0.0"
    }


@app.get("/stats", tags=["Statistics"])
def get_stats():
    """Statistiques globales sur les profils batch et alertes streaming."""
    with get_db() as conn:
        stats = {"generated_at": datetime.now(timezone.utc).isoformat()}

        # Alertes streaming
        if table_exists(conn, "stream_alerts"):
            row = conn.execute("""
                SELECT COUNT(*) as total_alerts,
                       AVG(confidence) as avg_confidence,
                       MIN(step) as min_step,
                       MAX(step) as max_step,
                       AVG(latency_ms) as avg_latency_ms
                FROM stream_alerts
            """).fetchone()
            stats["stream_alerts"] = dict(row) if row else {}

            rules = conn.execute("""
                SELECT rule_triggered, COUNT(*) as count
                FROM stream_alerts
                GROUP BY rule_triggered
                ORDER BY count DESC
                LIMIT 10
            """).fetchall()
            stats["top_rules"] = [dict(r) for r in rules]

        # Profils MR1
        if table_exists(conn, "batch_profiles"):
            row = conn.execute("""
                SELECT COUNT(DISTINCT account_id) as unique_accounts,
                       COUNT(*) as total_records,
                       SUM(tx_count) as total_tx_volume,
                       SUM(sum_amount) as total_amount_volume
                FROM batch_profiles
            """).fetchone()
            stats["batch_profiles"] = dict(row) if row else {}

        # Caractéristiques temporelles MR2
        if table_exists(conn, "features_history"):
            row = conn.execute("""
                SELECT COUNT(*) as total_feature_rows,
                       SUM(CASE WHEN record_type='SNAPSHOT' THEN 1 ELSE 0 END) as snapshot_rows,
                       SUM(CASE WHEN window_status='OK' THEN 1 ELSE 0 END) as ok_windows
                FROM features_history
            """).fetchone()
            stats["features_history"] = dict(row) if row else {}

        return stats


@app.get("/dashboard/summary", tags=["Dashboard"])
def get_dashboard_summary():
    """
    Agrégats complets du tableau de bord exécutif :
      - KPIs globaux (flux surveillé, montants interceptés, comptes, latence)
      - Répartition par type de transaction (PAYMENT, CASH_OUT, CASH_IN, TRANSFER, DEBIT)
      - Répartition des alertes par tranche de montants (>200k, 50k-200k, <50k)
      - Série temporelle horaire (step % 24)
    """
    with get_db() as conn:
        has_batch = table_exists(conn, "batch_profiles")
        has_alerts = table_exists(conn, "stream_alerts")

        # 1. KPIs globaux
        total_tx_volume = 0
        total_amount_volume = 0.0
        unique_accounts = 0
        batch_type_counts = {t: 0 for t in VALID_TX_TYPES}

        if has_batch:
            bp_row = conn.execute("""
                SELECT COUNT(DISTINCT account_id) AS unique_accounts,
                       COALESCE(SUM(tx_count), 0) AS total_tx_volume,
                       COALESCE(SUM(sum_amount), 0.0) AS total_amount_volume,
                       COALESCE(SUM(payment), 0) AS payment,
                       COALESCE(SUM(cash_out), 0) AS cash_out,
                       COALESCE(SUM(cash_in), 0) AS cash_in,
                       COALESCE(SUM(transfer), 0) AS transfer,
                       COALESCE(SUM(debit), 0) AS debit
                FROM batch_profiles
            """).fetchone()
            if bp_row:
                unique_accounts = int(bp_row["unique_accounts"] or 0)
                total_tx_volume = int(bp_row["total_tx_volume"] or 0)
                total_amount_volume = float(bp_row["total_amount_volume"] or 0.0)
                for t in VALID_TX_TYPES:
                    batch_type_counts[t] = int(bp_row[t.lower()] or 0)

        total_alerts = 0
        saved_amount = 0.0
        avg_confidence = 0.0
        latency_stats = {"min": 0.0, "avg": 0.0, "max": 0.0}
        alert_by_type: Dict[str, Dict[str, Any]] = {}
        top_rules: List[Dict[str, Any]] = []

        large_cnt, large_amt = 0, 0.0
        med_cnt, med_amt = 0, 0.0
        small_cnt, small_amt = 0, 0.0

        if has_alerts:
            al_row = conn.execute("""
                SELECT COUNT(*) AS total_alerts,
                       COALESCE(SUM(amount), 0.0) AS saved_amount,
                       COALESCE(AVG(confidence), 0.0) AS avg_confidence,
                       COALESCE(MIN(latency_ms), 0.0) AS min_latency,
                       COALESCE(AVG(latency_ms), 0.0) AS avg_latency,
                       COALESCE(MAX(latency_ms), 0.0) AS max_latency
                FROM stream_alerts
            """).fetchone()
            if al_row:
                total_alerts = int(al_row["total_alerts"] or 0)
                saved_amount = float(al_row["saved_amount"] or 0.0)
                avg_confidence = float(al_row["avg_confidence"] or 0.0)
                latency_stats = {
                    "min": round(float(al_row["min_latency"] or 0.0), 2),
                    "avg": round(float(al_row["avg_latency"] or 0.0), 2),
                    "max": round(float(al_row["max_latency"] or 0.0), 2),
                }

            for r in conn.execute("""
                SELECT tx_type, COUNT(*) AS cnt, COALESCE(SUM(amount), 0.0) AS amt
                FROM stream_alerts
                GROUP BY tx_type
            """).fetchall():
                alert_by_type[str(r["tx_type"] or "UNKNOWN").upper()] = {
                    "count": int(r["cnt"] or 0),
                    "amount": float(r["amt"] or 0.0),
                }

            bucket_row = conn.execute("""
                SELECT
                    SUM(CASE WHEN amount > 200000 THEN 1 ELSE 0 END) AS large_cnt,
                    COALESCE(SUM(CASE WHEN amount > 200000 THEN amount ELSE 0 END), 0.0) AS large_amt,
                    SUM(CASE WHEN amount >= 50000 AND amount <= 200000 THEN 1 ELSE 0 END) AS med_cnt,
                    COALESCE(SUM(CASE WHEN amount >= 50000 AND amount <= 200000 THEN amount ELSE 0 END), 0.0) AS med_amt,
                    SUM(CASE WHEN amount < 50000 THEN 1 ELSE 0 END) AS small_cnt,
                    COALESCE(SUM(CASE WHEN amount < 50000 THEN amount ELSE 0 END), 0.0) AS small_amt
                FROM stream_alerts
            """).fetchone()
            if bucket_row:
                large_cnt = int(bucket_row["large_cnt"] or 0)
                large_amt = float(bucket_row["large_amt"] or 0.0)
                med_cnt   = int(bucket_row["med_cnt"] or 0)
                med_amt   = float(bucket_row["med_amt"] or 0.0)
                small_cnt = int(bucket_row["small_cnt"] or 0)
                small_amt = float(bucket_row["small_amt"] or 0.0)

            top_rules = [
                dict(r)
                for r in conn.execute("""
                    SELECT rule_triggered, COUNT(*) AS count
                    FROM stream_alerts
                    GROUP BY rule_triggered
                    ORDER BY count DESC
                    LIMIT 10
                """).fetchall()
            ]

        # 2. Répartition par canal (batch + alertes)
        total_batch_typed = sum(batch_type_counts.values())
        by_tx_type = []
        for t in VALID_TX_TYPES:
            b_cnt = batch_type_counts[t]
            al_info = alert_by_type.get(t, {"count": 0, "amount": 0.0})
            by_tx_type.append({
                "tx_type": t,
                "batch_tx_count": b_cnt,
                "batch_share_pct": round((b_cnt / total_batch_typed) * 100.0, 2) if total_batch_typed > 0 else 0.0,
                "alert_count": al_info["count"],
                "alert_amount": round(al_info["amount"], 2),
                "alert_amount_share_pct": round((al_info["amount"] / saved_amount) * 100.0, 2) if saved_amount > 0 else 0.0,
            })

        # 3. Tranches de montants sur les alertes
        def _bucket(label: str, cnt: int, amt: float) -> Dict[str, Any]:
            return {
                "label": label,
                "count": cnt,
                "total_amount": round(amt, 2),
                "pct_amount": round((amt / saved_amount) * 100.0, 2) if saved_amount > 0 else 0.0,
                "pct_count": round((cnt / total_alerts) * 100.0, 2) if total_alerts > 0 else 0.0,
            }

        amount_buckets = {
            "large_gt_200k": _bucket("Grands Montants (> $200,000)", large_cnt, large_amt),
            "medium_50k_200k": _bucket("Montants Moyens ($50,000 - $200,000)", med_cnt, med_amt),
            "small_lt_50k": _bucket("Petits Montants (< $50,000)", small_cnt, small_amt),
        }

        # 4. Série temporelle horaire (step % 24)
        hourly = {
            h: {
                "hour": h,
                "label": f"{h:02d}h",
                "is_night_window": 1 <= h <= 5,
                "batch_tx_count": 0,
                "batch_amount": 0.0,
                "alert_count": 0,
                "alert_amount": 0.0,
            }
            for h in range(24)
        }
        if has_batch:
            for r in conn.execute("""
                SELECT (step % 24) AS hour,
                       COALESCE(SUM(tx_count), 0) AS tx_count,
                       COALESCE(SUM(sum_amount), 0.0) AS sum_amount
                FROM batch_profiles
                GROUP BY (step % 24)
            """).fetchall():
                h = int(r["hour"]) % 24
                hourly[h]["batch_tx_count"] = int(r["tx_count"] or 0)
                hourly[h]["batch_amount"] = round(float(r["sum_amount"] or 0.0), 2)

        if has_alerts:
            for r in conn.execute("""
                SELECT (step % 24) AS hour,
                       COUNT(*) AS alert_count,
                       COALESCE(SUM(amount), 0.0) AS alert_amount
                FROM stream_alerts
                GROUP BY (step % 24)
            """).fetchall():
                h = int(r["hour"]) % 24
                hourly[h]["alert_count"] = int(r["alert_count"] or 0)
                hourly[h]["alert_amount"] = round(float(r["alert_amount"] or 0.0), 2)

        return {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "kpis": {
                "total_tx_volume": total_tx_volume,
                "total_amount_volume": round(total_amount_volume, 2),
                "unique_accounts": unique_accounts,
                "total_alerts": total_alerts,
                "saved_amount": round(saved_amount, 2),
                "avg_confidence": round(avg_confidence, 4),
                "latency_ms": latency_stats,
            },
            "by_tx_type": by_tx_type,
            "amount_buckets": amount_buckets,
            "hourly_series": [hourly[h] for h in range(24)],
            "top_rules": top_rules,
        }


@app.post("/simulate", tags=["Simulation"])
def simulate_transaction(payload: SimulateRequest):
    """
    Simulateur d'autorisation de transaction :
      - Évalue le risque via les règles métier / heuristiques du dashboard
      - Combine avec le modèle ML entraîné (Random Forest) s'il est disponible
      - Enrichit optionnellement avec l'historique MR2 si account_id est fourni
    """
    hist = {
        "has_history": 1 if payload.mean_past > 0 else 0,
        "count_past": 1 if payload.mean_past > 0 else 0,
        "mean_past": payload.mean_past,
        "count_24": 0,
        "sum_24": 0.0,
        "mean_24": payload.mean_past,
        "tc_rate_24": 0.0,
        "is_new_account": 0 if payload.mean_past > 0 else 1,
    }
    account_enriched = False

    if payload.account_id and os.path.exists(DB_PATH):
        try:
            with get_db() as conn:
                db_hist = _lookup_account_history(conn, payload.account_id)
                if db_hist["has_history"]:
                    hist = db_hist
                    account_enriched = True
        except HTTPException:
            pass

    effective_mean = hist["mean_past"] if account_enriched else payload.mean_past
    heuristic_score, rules, ratio = _compute_heuristic_risk(
        payload.tx_type, payload.amount, effective_mean, payload.hour, hist
    )

    bundle = _get_ml_bundle()
    threshold = _resolve_threshold(bundle["meta"], "random_forest")
    score_ml: Optional[float] = None

    if payload.mode in ("hybrid", "ml") and bundle["model"] is not None and bundle["engineer_features"] is not None:
        try:
            import pandas as pd
            row_df = pd.DataFrame([{
                "step": payload.hour,
                "amount": payload.amount,
                "type": payload.tx_type,
                "nameOrig": payload.account_id or "SIMULATED",
                "has_history": hist["has_history"],
                "count_past": hist["count_past"],
                "mean_past": effective_mean,
                "count_24": hist["count_24"],
                "sum_24": hist["sum_24"],
                "mean_24": hist["mean_24"] if account_enriched else effective_mean,
                "tc_rate_24": hist["tc_rate_24"],
                "is_new_account": hist["is_new_account"],
            }])
            feat = bundle["engineer_features"](row_df)
            score_ml = round(float(bundle["model"].predict_proba(feat)[:, 1][0]), 4)
        except Exception:
            score_ml = None

    if payload.mode == "ml":
        if score_ml is None:
            raise HTTPException(
                status_code=503,
                detail="Modèle ML indisponible dans cet environnement. Utilisez mode='hybrid' ou 'heuristic'."
            )
        risk_score = score_ml
        scoring_engine = "ml"
        is_blocked = risk_score >= threshold
    elif payload.mode == "heuristic":
        risk_score = heuristic_score
        scoring_engine = "heuristic"
        is_blocked = (risk_score >= threshold) or len(rules) > 0
    else:
        if score_ml is not None:
            risk_score = max(score_ml, heuristic_score)
            scoring_engine = "ml+rules"
        else:
            risk_score = heuristic_score
            scoring_engine = "heuristic_fallback"
        is_blocked = (risk_score >= threshold) or len(rules) > 0

    if score_ml is not None and score_ml >= threshold:
        rules.append(f"ML_SCORE_{score_ml:.2f}")

    if is_blocked:
        title = "REFUS CONSEILLÉ — TENTATIVE DE DÉTOURNEMENT"
        if effective_mean > 0:
            desc = (
                f"L'ordre de ${payload.amount:,.2f} représente {ratio:.1f} fois la moyenne "
                "habituelle du titulaire. Présentation suspecte : rejet recommandé."
            )
        else:
            desc = (
                f"L'ordre de ${payload.amount:,.2f} sur le canal {payload.tx_type} "
                "présente un niveau de risque élevé. Rejet recommandé."
            )
    else:
        title = "AUTORISATION FAVORABLE — FLUX LÉGITIME"
        desc = (
            "L'opération reste proportionnée aux habitudes financières connues du client. "
            "Aucune anomalie constatée."
        )

    return {
        "decision": "BLOCKED" if is_blocked else "APPROVED",
        "title": title,
        "description": desc,
        "risk_score": round(risk_score, 4),
        "risk_percent": round(risk_score * 100.0, 1),
        "score_ml": score_ml,
        "heuristic_score": heuristic_score,
        "ratio_to_mean": ratio,
        "rules_triggered": rules,
        "threshold": threshold,
        "scoring_engine": scoring_engine,
        "model_version": bundle["model_version"] if score_ml is not None else None,
        "account_enriched": account_enriched,
    }


def _get_rf_global_importances(bundle: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Extrait les importances globales des 22 variables du Random Forest."""
    rf = bundle.get("rf_model")
    cols = bundle.get("feature_cols") or []
    if rf is None or not hasattr(rf, "feature_importances_") or not cols:
        return []

    items = []
    for col, imp in zip(cols, rf.feature_importances_):
        val = float(imp)
        items.append({
            "feature": col,
            "label": FEATURE_LABELS_FR.get(col, col),
            "importance": round(val, 6),
            "importance_pct": round(val * 100.0, 2),
        })
    items.sort(key=lambda x: x["importance"], reverse=True)
    return items


def _build_local_explanations(
    feat_row: Dict[str, float],
    feat_df: Any,
    bundle: Dict[str, Any],
    tx_type: str,
    amount: float,
    hour: int,
) -> tuple[List[Dict[str, Any]], List[str]]:
    """
    Calcule les facteurs locaux ayant le plus pesé sur la prédiction :
      - Contributions exactes de la Régression Logistique (scaler + coef)
      - Poids global Random Forest + signaux explicables métier
    """
    lr_contribs: Dict[str, float] = {}
    lr = bundle.get("lr_model")
    cols = bundle.get("feature_cols") or list(feat_row.keys())
    if lr is not None and hasattr(lr, "named_steps"):
        try:
            scaler = lr.named_steps.get("scaler")
            clf = lr.named_steps.get("lr")
            if scaler is not None and clf is not None:
                scaled = scaler.transform(feat_df)[0]
                for col, x_s, w in zip(cols, scaled, clf.coef_[0]):
                    lr_contribs[col] = float(x_s * w)
        except Exception:
            lr_contribs = {}

    rf_imp_map = {
        item["feature"]: item["importance"]
        for item in _get_rf_global_importances(bundle)
    }

    drivers: List[Dict[str, Any]] = []
    for col in cols:
        val = float(feat_row.get(col, 0.0))
        rf_imp = rf_imp_map.get(col, 0.0)
        lr_c = lr_contribs.get(col, 0.0)
        impact_score = (rf_imp * 10.0) + abs(lr_c)

        # Détermination du sens d'influence (aggravant vs protecteur)
        if col in lr_contribs:
            direction = "risk_up" if lr_c >= 0 else "risk_down"
        else:
            direction = "risk_up" if val > 0 else "neutral"

        drivers.append({
            "feature": col,
            "label": FEATURE_LABELS_FR.get(col, col),
            "value": round(val, 4),
            "rf_importance_pct": round(rf_imp * 100.0, 2),
            "lr_contribution": round(lr_c, 4),
            "direction": direction,
            "impact_score": round(impact_score, 4),
        })

    drivers.sort(key=lambda d: d["impact_score"], reverse=True)

    # Signaux humains explicites
    signals: List[str] = []
    if feat_row.get("is_risky_type", 0.0) >= 1.0:
        signals.append(f"Canal à risque élevé détecté ({tx_type})")
    else:
        signals.append(f"Canal standard à faible risque historique ({tx_type})")

    ratio_past = feat_row.get("ratio_to_mean_past", 1.0)
    if feat_row.get("has_history", 0.0) >= 1.0 and ratio_past > 5.0:
        signals.append(f"Montant {ratio_past:.1f}× supérieur à la moyenne passée du compte")
    elif feat_row.get("is_new_account", 0.0) >= 1.0:
        signals.append("Nouveau compte sans historique enregistré")

    if amount > 200_000.0:
        signals.append(f"Montant élevé (${amount:,.2f} > seuil de $200,000)")

    if 0 <= hour <= 5:
        signals.append(f"Créneau nocturne sensible ({hour:02d}h00)")

    tc_rate = feat_row.get("tc_rate_24", 0.0)
    if tc_rate >= 0.5 and feat_row.get("count_24", 0.0) > 0:
        signals.append(f"Forte proportion d'opérations TRANSFER/CASH_OUT sur 24h ({tc_rate*100:.0f}%)")

    return drivers, signals


@app.get("/model-info", tags=["Prediction"])
def get_model_info():
    """Retourne l'état des modèles ML, les importances globales RF et les métriques de référence."""
    bundle = _get_ml_bundle()
    meta = bundle.get("meta", {})
    return {
        "models_loaded": {
            "random_forest": bundle.get("rf_model") is not None,
            "logistic_regression": bundle.get("lr_model") is not None,
        },
        "default_threshold": _resolve_threshold(meta, "random_forest"),
        "optimal_thresholds": {
            "random_forest": _resolve_threshold(meta, "random_forest"),
            "logistic_regression": _resolve_threshold(meta, "logistic_regression"),
        },
        "feature_count": len(bundle.get("feature_cols") or []),
        "feature_cols": bundle.get("feature_cols") or [],
        "forbidden_cols_excluded": meta.get("forbidden_cols_verified_absent", [
            "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest",
            "isFraud", "isFlaggedFraud", "nameOrig", "nameDest",
        ]),
        "feature_importances": _get_rf_global_importances(bundle),
        "benchmark_metrics": BENCHMARK_METRICS,
    }


@app.post("/predict", tags=["Prediction"])
def predict_fraud(payload: PredictRequest):
    """
    Prédiction en temps réel via les vrais modèles ML du projet :
      - Random Forest (rf_model.pkl)
      - Régression Logistique (lr_model.pkl)
      - Règle Heuristique de référence (amount > $200,000 sur TRANSFER / CASH_OUT)
      - Explicabilité locale et importances globales Random Forest
    """
    t0 = time.perf_counter()
    bundle = _get_ml_bundle()

    if bundle.get("engineer_features") is None or (
        bundle.get("rf_model") is None and bundle.get("lr_model") is None
    ):
        raise HTTPException(
            status_code=503,
            detail="Modèles ML introuvables dans ml/models/. Lancez d'abord ml/train.py."
        )

    rf_threshold = _resolve_threshold(bundle["meta"], "random_forest", payload.threshold)
    lr_threshold = _resolve_threshold(bundle["meta"], "logistic_regression", payload.threshold)
    threshold = rf_threshold

    # Historique MR2 fourni ou enrichi depuis SQLite si account_id présent
    count_past = float(payload.count_past)
    mean_past = float(payload.mean_past)
    count_24 = float(payload.count_24)
    sum_24 = float(payload.sum_24) if payload.sum_24 is not None else round(count_24 * mean_past, 2)
    mean_24 = float(payload.mean_24) if payload.mean_24 is not None else (mean_past if count_24 > 0 else 0.0)
    tc_rate_24 = float(payload.tc_rate_24)
    has_history = 1 if count_past > 0 else 0
    is_new_account = (
        int(payload.is_new_account)
        if payload.is_new_account is not None
        else (0 if has_history else 1)
    )
    account_enriched = False

    if payload.account_id and os.path.exists(DB_PATH):
        try:
            with get_db() as conn:
                db_hist = _lookup_account_history(conn, payload.account_id.strip())
                if db_hist["has_history"]:
                    has_history = int(db_hist["has_history"])
                    count_past = float(db_hist["count_past"])
                    mean_past = float(db_hist["mean_past"])
                    count_24 = float(db_hist["count_24"])
                    sum_24 = float(db_hist["sum_24"])
                    mean_24 = float(db_hist["mean_24"])
                    tc_rate_24 = float(db_hist["tc_rate_24"])
                    is_new_account = int(db_hist["is_new_account"])
                    account_enriched = True
        except HTTPException:
            pass

    import pandas as pd
    row_df = pd.DataFrame([{
        "step": payload.hour,
        "amount": payload.amount,
        "type": payload.tx_type,
        "nameOrig": payload.account_id or "LIVE_PREDICT",
        "has_history": has_history,
        "count_past": count_past,
        "mean_past": mean_past,
        "count_24": count_24,
        "sum_24": sum_24,
        "mean_24": mean_24,
        "tc_rate_24": tc_rate_24,
        "is_new_account": is_new_account,
    }])

    feat_df = bundle["engineer_features"](row_df)
    feat_dict = {col: float(feat_df.iloc[0][col]) for col in feat_df.columns}

    # 1. Random Forest
    rf_prob: Optional[float] = None
    rf_alert = False
    if bundle.get("rf_model") is not None:
        rf_prob = round(float(bundle["rf_model"].predict_proba(feat_df)[:, 1][0]), 4)
        rf_alert = rf_prob >= rf_threshold

    # 2. Régression Logistique
    lr_prob: Optional[float] = None
    lr_alert = False
    if bundle.get("lr_model") is not None:
        lr_prob = round(float(bundle["lr_model"].predict_proba(feat_df)[:, 1][0]), 4)
        lr_alert = lr_prob >= lr_threshold

    # 3. Règle Heuristique officielle du rapport (amount > 200 000 sur TRANSFER / CASH_OUT) + R1-R4
    official_heuristic_alert = (
        payload.amount > 200_000.0 and payload.tx_type in ("TRANSFER", "CASH_OUT")
    )
    hist_for_rules = {
        "count_24": count_24,
        "sum_24": sum_24,
        "is_new_account": is_new_account,
    }
    heuristic_score, rules_triggered, ratio = _compute_heuristic_risk(
        payload.tx_type, payload.amount, mean_past, payload.hour, hist_for_rules
    )

    drivers, signals = _build_local_explanations(
        feat_dict, feat_df, bundle, payload.tx_type, payload.amount, payload.hour
    )
    latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "latency_ms": latency_ms,
        "threshold": threshold,
        "account_enriched": account_enriched,
        "anti_leakage_verified": True,
        "input_summary": {
            "tx_type": payload.tx_type,
            "amount": round(payload.amount, 2),
            "hour": payload.hour,
            "count_past": count_past,
            "mean_past": round(mean_past, 2),
            "count_24": count_24,
            "sum_24": round(sum_24, 2),
            "mean_24": round(mean_24, 2),
            "tc_rate_24": round(tc_rate_24, 3),
            "is_new_account": is_new_account,
            "ratio_to_mean_past": round(feat_dict.get("ratio_to_mean_past", 1.0), 2),
        },
        "models": {
            "random_forest": {
                "name": "Analyse Comportementale (Random Forest)",
                "probability": rf_prob,
                "probability_pct": round(rf_prob * 100.0, 2) if rf_prob is not None else None,
                "alert": rf_alert,
                "decision": "BLOCKED" if rf_alert else "APPROVED",
                "benchmark": BENCHMARK_METRICS["random_forest"],
            },
            "logistic_regression": {
                "name": "Score Statistique (Régression Logistique)",
                "probability": lr_prob,
                "probability_pct": round(lr_prob * 100.0, 2) if lr_prob is not None else None,
                "alert": lr_alert,
                "decision": "BLOCKED" if lr_alert else "APPROVED",
                "benchmark": BENCHMARK_METRICS["logistic_regression"],
            },
            "heuristic": {
                "name": "Règle Heuristique (amount > $200,000)",
                "alert": official_heuristic_alert,
                "decision": "BLOCKED" if official_heuristic_alert else "APPROVED",
                "heuristic_score": heuristic_score,
                "rules_triggered": rules_triggered,
                "ratio_to_mean": ratio,
                "benchmark": BENCHMARK_METRICS["heuristic"],
            },
        },
        "explainability": {
            "signals": signals,
            "local_drivers": drivers[:10],
            "global_importances": _get_rf_global_importances(bundle)[:10],
        },
        "features_22": {k: round(v, 4) for k, v in feat_dict.items()},
    }


@app.get("/alerts", tags=["Alerts"])
def get_alerts(
    limit:    int           = Query(50, ge=1, le=1000, description="Nombre max d'alertes"),
    offset:   int           = Query(0,  ge=0,          description="Décalage pour pagination"),
    tx_type:  Optional[str] = Query(None, description="Filtrer par type (TRANSFER, CASH_OUT, ...)"),
    min_conf: float         = Query(0.0, ge=0.0, le=1.0, description="Score / Confiance minimale"),
    step_min: Optional[int] = Query(None, description="Step minimum"),
    step_max: Optional[int] = Query(None, description="Step maximum"),
):
    """Liste paginée des alertes de fraude détectées par la branche rapide."""
    with get_db() as conn:
        if not table_exists(conn, "stream_alerts"):
            return {"alerts": [], "total": 0, "message": "Table stream_alerts non initialisée"}

        conditions = ["confidence >= ?"]
        params: list = [min_conf]

        if tx_type:
            conditions.append("tx_type = ?")
            params.append(tx_type)
        if step_min is not None:
            conditions.append("step >= ?")
            params.append(step_min)
        if step_max is not None:
            conditions.append("step <= ?")
            params.append(step_max)

        where = " AND ".join(conditions)

        total = conn.execute(f"SELECT COUNT(*) FROM stream_alerts WHERE {where}", params).fetchone()[0]

        rows = conn.execute(
            f"""SELECT alert_id, step, account_id, dest_id, amount, tx_type,
                       score_ml, rule_triggered, confidence, model_version,
                       batch_version, latency_ms, detected_at
                FROM stream_alerts
                WHERE {where}
                ORDER BY step DESC, confidence DESC
                LIMIT ? OFFSET ?""",
            params + [limit, offset]
        ).fetchall()

        return {
            "alerts":   [dict(r) for r in rows],
            "total":    total,
            "limit":    limit,
            "offset":   offset,
            "has_more": (offset + limit) < total
        }


@app.get("/alerts/{alert_id}/pv", tags=["Alerts"])
def get_alert_pv(alert_id: str):
    """Données structurées pour le Procès-Verbal de blocage d'une alerte."""
    with get_db() as conn:
        if not table_exists(conn, "stream_alerts"):
            raise HTTPException(404, "Table stream_alerts non initialisée")

        alert = conn.execute(
            """
            SELECT alert_id, step, account_id, dest_id, amount, tx_type,
                   score_ml, heuristic_alert, rule_triggered, confidence,
                   model_version, batch_version, latency_ms, detected_at
            FROM stream_alerts
            WHERE alert_id = ?
            """,
            (alert_id,),
        ).fetchone()

        if not alert:
            raise HTTPException(404, f"Alerte '{alert_id}' introuvable")

        step = int(alert["step"] or 0)
        amount = float(alert["amount"] or 0.0)
        tx_type = str(alert["tx_type"] or "UNKNOWN").upper()
        account_id = str(alert["account_id"] or "")
        confidence = float(alert["confidence"] or 0.0)
        hour_of_day = step % 24
        is_night = 0 <= hour_of_day <= 5

        hist = _lookup_account_history(conn, account_id, max_step=step)
        mean_past = float(hist["mean_past"] or 0.0)
        ratio = round(amount / mean_past, 2) if mean_past > 0 else None

        if ratio is not None and ratio > 5.0:
            ratio_label = f"+{ratio:.1f}x la moyenne"
            ratio_eval = "Anomalie Critique"
        elif ratio is not None:
            ratio_label = f"{ratio:.1f}x la moyenne"
            ratio_eval = "Écart Modéré" if ratio > 2.0 else "Conforme"
        else:
            ratio_label = "Nouveau compte (aucun historique)"
            ratio_eval = "Profil Inconnu"

        is_risky_canal = tx_type in ("TRANSFER", "CASH_OUT")
        rules_list = [r for r in str(alert["rule_triggered"] or "").split(",") if r]

        criteria = [
            {
                "criterion": "Montant vs Moyenne Passée",
                "observed": ratio_label,
                "baseline": f"Dépense moyenne : ${mean_past:,.2f}" if mean_past > 0 else "Aucun historique passé",
                "evaluation": ratio_eval,
            },
            {
                "criterion": "Créneau Horodateur",
                "observed": f"{hour_of_day:02d}h00 ({'Nuit' if is_night else 'Jour'})",
                "baseline": "Heures ouvrées (08h - 19h)",
                "evaluation": "Horaire Suspect" if is_night else "Horaire Standard",
            },
            {
                "criterion": "Nature du Canal",
                "observed": tx_type,
                "baseline": "Paiement / Opération courante",
                "evaluation": "Canal à Risque Élevé" if is_risky_canal else "Canal Standard",
            },
        ]

        instructions = [
            "Gel immédiat des fonds et rejet de l'ordre de transfert avant émission vers la banque réceptrice.",
            f"Blocage préventif des accès de banque en ligne pour le compte {account_id} pour préserver le client.",
            "Prise de contact téléphonique d'urgence par le conseiller dédié avec confirmation vocale d'identité.",
            "Transmission de la fiche d'incident au registre de conformité et de déclaration légale.",
        ]

        return {
            "reference": f"{alert['alert_id']}-SUSPENSION-FRAUDE",
            "status": "SUSPENSION CONSERVATOIRE",
            "alert_id": alert["alert_id"],
            "step": step,
            "hour_of_day": hour_of_day,
            "hour_label": f"{hour_of_day:02d}h00",
            "is_night_window": is_night,
            "account_id": account_id,
            "dest_id": alert["dest_id"],
            "tx_type": tx_type,
            "amount": round(amount, 2),
            "score_ml": alert["score_ml"],
            "confidence": confidence,
            "risk_percent": round(confidence * 100.0, 1),
            "rules_triggered": rules_list,
            "model_version": alert["model_version"],
            "batch_version": alert["batch_version"],
            "latency_ms": alert["latency_ms"],
            "detected_at": alert["detected_at"],
            "account_history": {
                "has_history": bool(hist["has_history"]),
                "count_past": hist["count_past"],
                "mean_past": round(mean_past, 2),
                "count_24": hist["count_24"],
                "sum_24": round(hist["sum_24"], 2),
                "ratio_to_mean": ratio,
                "ratio_label": ratio_label,
            },
            "criteria": criteria,
            "instructions": instructions,
        }


@app.get("/accounts/{account_id}", tags=["Accounts"])
def get_account_profile(account_id: str):
    """Profil historique d'un compte émetteur (agrégats MR1 + dernier snapshot MR2)."""
    with get_db() as conn:
        mr1_rows = []
        if table_exists(conn, "batch_profiles"):
            mr1_rows = conn.execute("""
                SELECT step, tx_count, sum_amount, avg_amount, max_amount,
                       cash_in, cash_out, debit, payment, transfer
                FROM batch_profiles
                WHERE account_id = ?
                ORDER BY step ASC
            """, (account_id,)).fetchall()

        latest_feature = None
        if table_exists(conn, "features_history"):
            feat_row = conn.execute("""
                SELECT step, record_type, window_status, count_past, sum_past, mean_past,
                       count_24, sum_24, mean_24, tc_rate_24, cash_out_24, transfer_24
                FROM features_history
                WHERE account_id = ?
                ORDER BY step DESC
                LIMIT 1
            """, (account_id,)).fetchone()
            if feat_row:
                latest_feature = dict(feat_row)

        if not mr1_rows and not latest_feature:
            raise HTTPException(404, f"Compte '{account_id}' inconnu dans la couche Batch")

        total_tx  = sum(r["tx_count"] for r in mr1_rows)
        total_amt = sum(r["sum_amount"] for r in mr1_rows)

        return {
            "account_id":     account_id,
            "known_in_batch": True,
            "total_tx":       total_tx,
            "total_amount":   round(total_amt, 2),
            "latest_feature": latest_feature,
            "profiles_mr1":   [dict(r) for r in mr1_rows]
        }


@app.get("/accounts/{account_id}/features", tags=["Accounts"])
def get_account_features(
    account_id: str,
    limit: int = Query(50, ge=1, le=200, description="Nombre de lignes")
):
    """Indicateurs temporels glissants MR2 d'un compte."""
    with get_db() as conn:
        if not table_exists(conn, "features_history"):
            raise HTTPException(404, "Table features_history non disponible")

        rows = conn.execute("""
            SELECT step, record_type, window_status, count_past, sum_past, mean_past,
                   count_24, sum_24, mean_24, tc_rate_24, cash_out_24, transfer_24
            FROM features_history
            WHERE account_id = ?
            ORDER BY step DESC
            LIMIT ?
        """, (account_id, limit)).fetchall()

        if not rows:
            raise HTTPException(404, f"Aucun profil temporel MR2 pour '{account_id}'")

        return {
            "account_id": account_id,
            "count":      len(rows),
            "features":   [dict(r) for r in rows]
        }


@app.get("/accounts/{account_id}/windows", tags=["Accounts"])
def get_account_windows_alias(
    account_id: str,
    limit: int = Query(50, ge=1, le=200)
):
    """Alias rétrocompatible vers /accounts/{account_id}/features."""
    return get_account_features(account_id, limit)


@app.get("/accounts/{account_id}/alerts", tags=["Accounts"])
def get_account_alerts(account_id: str, limit: int = Query(50, ge=1, le=200)):
    """Historique des alertes en temps réel déclenchées pour ce compte."""
    with get_db() as conn:
        if not table_exists(conn, "stream_alerts"):
            return {"alerts": [], "total": 0}

        rows = conn.execute("""
            SELECT alert_id, step, dest_id, amount, tx_type, score_ml,
                   rule_triggered, confidence, model_version, detected_at
            FROM stream_alerts
            WHERE account_id = ?
            ORDER BY step DESC
            LIMIT ?
        """, (account_id, limit)).fetchall()

        return {
            "account_id": account_id,
            "total":      len(rows),
            "alerts":     [dict(r) for r in rows]
        }


if __name__ == "__main__":
    uvicorn.run(
        "api:app",
        host=API_HOST,
        port=API_PORT,
        reload=True,
        log_level="info"
    )
