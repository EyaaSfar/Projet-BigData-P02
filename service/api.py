#!/usr/bin/env python3
"""
api.py — API FastAPI de consultation des alertes PaySim
=========================================================
Architecture Lambda — Couche de Service (Serving Layer)

Routes :
  GET /health                           — Statut de l'API et de la base
  GET /stats                            — Statistiques globales (batch + speed)
  GET /alerts?limit=&tx_type=&min_conf= — Liste paginée des alertes de fraude
  GET /accounts/{account_id}            — Profil agrégé d'un compte (MR1 + MR2)
  GET /accounts/{account_id}/features   — Historique glissant MR2 (strictly past)
  GET /accounts/{account_id}/windows    — Alias de compatibilité
  GET /accounts/{account_id}/alerts     — Alertes en continu d'un compte

Usage:
    uvicorn service.api:app --host 0.0.0.0 --port 8000 --reload
"""

import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Optional

try:
    from fastapi import FastAPI, HTTPException, Query
    from fastapi.middleware.cors import CORSMiddleware
    from fastapi.responses import JSONResponse
    import uvicorn
except ImportError:
    print("❌ FastAPI non installé. Lancez: pip install fastapi uvicorn")
    exit(1)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
DB_PATH  = os.getenv("SQLITE_DB_PATH", "data/fraud_view.db")
API_HOST = os.getenv("API_HOST", "0.0.0.0")
API_PORT = int(os.getenv("API_PORT", "8000"))

# ---------------------------------------------------------------------------
# Application FastAPI
# ---------------------------------------------------------------------------
app = FastAPI(
    title="PaySim Fraud Detection API",
    description="API de consultation des alertes de fraude — Architecture Lambda PaySim",
    version="2.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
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
# Routes
# ---------------------------------------------------------------------------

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
