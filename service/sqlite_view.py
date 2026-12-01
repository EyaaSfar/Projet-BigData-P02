#!/usr/bin/env python3
"""
sqlite_view.py — Vue Batch SQLite (Serving Layer)
==================================================
Importe les résultats HDFS des jobs MapReduce dans une base SQLite
locale pour requêtage rapide par l'API et enrichissement du Speed Layer.

Tables :
  - batch_profiles   : sorties MR1 (profils compte / heure / types)
  - features_history : sorties MR2 (indicateurs temporels glissants strictly past)
  - stream_alerts    : alertes temps réel du consumer Kafka (enrichies)

Usage:
    python service/sqlite_view.py --mr1 path/to/mr1_output
                                   --mr2 path/to/mr2_output
                                   [--db data/fraud_view.db]
"""

import argparse
import logging
import os
import sqlite3
from pathlib import Path
from typing import Any, Dict, Optional

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("paysim.sqlite_view")

# ---------------------------------------------------------------------------
# Initialisation de la base
# ---------------------------------------------------------------------------
def init_db(db_path: str) -> sqlite3.Connection:
    os.makedirs(os.path.dirname(db_path) if os.path.dirname(db_path) else ".", exist_ok=True)
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA cache_size=-64000;")  # 64 MB cache

    # Profils compte/step (MR1 : 11 colonnes)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS batch_profiles (
            account_id   TEXT NOT NULL,
            step         INTEGER NOT NULL,
            tx_count     INTEGER NOT NULL,
            sum_amount   REAL NOT NULL,
            avg_amount   REAL NOT NULL,
            max_amount   REAL NOT NULL,
            cash_in      INTEGER NOT NULL,
            cash_out     INTEGER NOT NULL,
            debit        INTEGER NOT NULL,
            payment      INTEGER NOT NULL,
            transfer     INTEGER NOT NULL,
            PRIMARY KEY(account_id, step)
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_bp_account ON batch_profiles(account_id);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_bp_step    ON batch_profiles(step);")

    # Indicateurs temporels passés (MR2 : 13 colonnes)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS features_history (
            account_id     TEXT NOT NULL,
            step           INTEGER NOT NULL,
            record_type    TEXT NOT NULL,    -- 'FEATURE' ou 'SNAPSHOT'
            window_status  TEXT NOT NULL,    -- 'NO_HISTORY', 'INCOMPLETE', 'EMPTY_WINDOW', 'OK'
            count_past     INTEGER NOT NULL,
            sum_past       REAL NOT NULL,
            mean_past      REAL,             -- NULL si NA
            count_24       INTEGER NOT NULL,
            sum_24         REAL NOT NULL,
            mean_24        REAL,             -- NULL si NA
            tc_rate_24     REAL,             -- NULL si NA (taux TRANSFER + CASH_OUT)
            cash_out_24    INTEGER NOT NULL,
            transfer_24    INTEGER NOT NULL,
            PRIMARY KEY(account_id, step, record_type)
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_fh_account ON features_history(account_id);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_fh_acc_step ON features_history(account_id, step);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_fh_snapshot ON features_history(account_id, record_type);")

    # Vue de compatibilité sliding_windows pour les anciens composants si besoin
    conn.execute("""
        CREATE VIEW IF NOT EXISTS sliding_windows AS
        SELECT account_id, step, (step - 24) AS window_start, step AS window_end,
               count_24 AS tx_count, sum_24 AS window_sum,
               CASE WHEN sum_24 > 500000 OR count_24 > 10 THEN 'ALERT' ELSE 'NORMAL' END AS alert_status,
               0 AS fraud_in_window
        FROM features_history;
    """)

    # Alertes streaming
    conn.execute("""
        CREATE TABLE IF NOT EXISTS stream_alerts (
            id             INTEGER PRIMARY KEY AUTOINCREMENT,
            alert_id       TEXT UNIQUE NOT NULL,
            step           INTEGER,
            account_id     TEXT,
            dest_id        TEXT,
            amount         REAL,
            tx_type        TEXT,
            score_ml       REAL,
            heuristic_alert INTEGER DEFAULT 0,
            rule_triggered TEXT,
            confidence     REAL,
            model_version  TEXT,
            batch_version  TEXT,
            is_fraud_label INTEGER,
            latency_ms     REAL,
            detected_at    TEXT,
            raw_message    TEXT
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_sa_account ON stream_alerts(account_id);")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_sa_step    ON stream_alerts(step);")

    conn.commit()
    logger.info(f"✓ Base SQLite initialisée: {db_path}")
    return conn

# ---------------------------------------------------------------------------
# Import MR1 (Profils compte/step)
# Format : account \t step \t count \t sum \t mean \t max \t CASH_IN \t CASH_OUT \t DEBIT \t PAYMENT \t TRANSFER
# ---------------------------------------------------------------------------
def import_mr1(conn: sqlite3.Connection, mr1_dir: str) -> int:
    total = 0
    mr1_path = Path(mr1_dir)

    if not mr1_path.exists():
        logger.warning(f"Répertoire MR1 non trouvé : {mr1_dir}")
        return 0

    files = [p for p in mr1_path.glob("**/*") if p.is_file() and not p.name.startswith(("_", "."))]

    for fpath in files:
        if "rejected" in fpath.parts or fpath.suffix in (".crc", ".xml"):
            continue
        logger.info(f"  Import MR1: {fpath.name}")
        batch = []
        with open(fpath, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("account"):
                    continue
                parts = line.split("\t")
                if len(parts) < 11:
                    continue
                try:
                    account_id = parts[0]
                    step       = int(parts[1])
                    count      = int(parts[2])
                    sum_amt    = float(parts[3])
                    mean_amt   = float(parts[4])
                    max_amt    = float(parts[5])
                    cash_in    = int(parts[6])
                    cash_out   = int(parts[7])
                    debit      = int(parts[8])
                    payment    = int(parts[9])
                    transfer   = int(parts[10])

                    batch.append((
                        account_id, step, count, sum_amt, mean_amt, max_amt,
                        cash_in, cash_out, debit, payment, transfer
                    ))
                except (ValueError, IndexError):
                    continue

                if len(batch) >= 5000:
                    conn.executemany("""
                        INSERT OR REPLACE INTO batch_profiles
                        (account_id, step, tx_count, sum_amount, avg_amount, max_amount,
                         cash_in, cash_out, debit, payment, transfer)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?)
                    """, batch)
                    total += len(batch)
                    batch = []

        if batch:
            conn.executemany("""
                INSERT OR REPLACE INTO batch_profiles
                (account_id, step, tx_count, sum_amount, avg_amount, max_amount,
                 cash_in, cash_out, debit, payment, transfer)
                VALUES (?,?,?,?,?,?,?,?,?,?,?)
            """, batch)
            total += len(batch)

    conn.commit()
    logger.info(f"  ✓ {total:,} enregistrements MR1 importés")
    return total

# ---------------------------------------------------------------------------
# Import MR2 (Indicateurs historiques passés)
# Format : account \t step \t record_type \t window_status \t countPast \t sumPast \t meanPast \t count24 \t sum24 \t mean24 \t tcRate24 \t cashOut24 \t transfer24
# ---------------------------------------------------------------------------
def _parse_float(val: str) -> Optional[float]:
    if val == "NA" or not val:
        return None
    try:
        return float(val)
    except ValueError:
        return None

def import_mr2(conn: sqlite3.Connection, mr2_dir: str) -> int:
    total = 0
    mr2_path = Path(mr2_dir)

    if not mr2_path.exists():
        logger.warning(f"Répertoire MR2 non trouvé : {mr2_dir}")
        return 0

    files = [p for p in mr2_path.glob("**/*") if p.is_file() and not p.name.startswith(("_", "."))]

    for fpath in files:
        if "quality" in fpath.parts or "rejected" in fpath.parts or fpath.suffix in (".crc", ".tsv", ".xml"):
            if fpath.suffix == ".tsv" and fpath.name in ("schema.tsv", "counters.tsv"):
                continue
        logger.info(f"  Import MR2: {fpath.name}")
        batch = []
        with open(fpath, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("account"):
                    continue
                parts = line.split("\t")
                if len(parts) < 13:
                    continue
                try:
                    account_id    = parts[0]
                    step          = int(parts[1])
                    record_type   = parts[2]
                    window_status = parts[3]
                    count_past    = int(parts[4])
                    sum_past      = float(parts[5])
                    mean_past     = _parse_float(parts[6])
                    count_24      = int(parts[7])
                    sum_24        = float(parts[8])
                    mean_24       = _parse_float(parts[9])
                    tc_rate_24    = _parse_float(parts[10])
                    cash_out_24   = int(parts[11])
                    transfer_24   = int(parts[12])

                    batch.append((
                        account_id, step, record_type, window_status,
                        count_past, sum_past, mean_past,
                        count_24, sum_24, mean_24, tc_rate_24,
                        cash_out_24, transfer_24
                    ))
                except (ValueError, IndexError):
                    continue

                if len(batch) >= 5000:
                    conn.executemany("""
                        INSERT OR REPLACE INTO features_history
                        (account_id, step, record_type, window_status,
                         count_past, sum_past, mean_past,
                         count_24, sum_24, mean_24, tc_rate_24,
                         cash_out_24, transfer_24)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                    """, batch)
                    total += len(batch)
                    batch = []

        if batch:
            conn.executemany("""
                INSERT OR REPLACE INTO features_history
                (account_id, step, record_type, window_status,
                 count_past, sum_past, mean_past,
                 count_24, sum_24, mean_24, tc_rate_24,
                 cash_out_24, transfer_24)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, batch)
            total += len(batch)

    conn.commit()
    logger.info(f"  ✓ {total:,} enregistrements MR2 importés")
    return total

# ---------------------------------------------------------------------------
# Consultation de l'historique par le Consumer ou l'API (Anti-fuite)
# ---------------------------------------------------------------------------
def get_latest_history(
    conn: sqlite3.Connection,
    account_id: str,
    current_step: Optional[int] = None
) -> Dict[str, Any]:
    """
    Retourne les indicateurs historiques autorisés pour un compte.
    Si current_step est précisé, ne retourne QUE les profils avec step <= current_step.
    Si aucun profil passé n'existe, retourne le profil par défaut (compte nouveau / sans passé).
    """
    query = """
        SELECT record_type, window_status, count_past, sum_past, mean_past,
               count_24, sum_24, mean_24, tc_rate_24, cash_out_24, transfer_24, step
        FROM features_history
        WHERE account_id = ?
    """
    params: list = [account_id]

    if current_step is not None:
        query += " AND step <= ?"
        params.append(current_step)

    # Privilégier le pas le plus récent, puis SNAPSHOT
    query += " ORDER BY step DESC, (CASE WHEN record_type='SNAPSHOT' THEN 1 ELSE 0 END) DESC LIMIT 1"

    row = conn.execute(query, params).fetchone()
    if row:
        return {
            "has_history":   1,
            "record_type":   row[0],
            "window_status": row[1],
            "count_past":    row[2],
            "sum_past":      row[3],
            "mean_past":     row[4] if row[4] is not None else 0.0,
            "count_24":      row[5],
            "sum_24":        row[6],
            "mean_24":       row[7] if row[7] is not None else 0.0,
            "tc_rate_24":    row[8] if row[8] is not None else 0.0,
            "cash_out_24":   row[9],
            "transfer_24":   row[10],
            "batch_step":    row[11],
            "is_new_account": 0
        }

    # Aucun passé pour ce compte (nouveau compte dans le batch)
    return {
        "has_history":   0,
        "record_type":   "NONE",
        "window_status": "NO_HISTORY",
        "count_past":    0,
        "sum_past":      0.0,
        "mean_past":     0.0,
        "count_24":      0,
        "sum_24":        0.0,
        "mean_24":       0.0,
        "tc_rate_24":    0.0,
        "cash_out_24":   0,
        "transfer_24":   0,
        "batch_step":    0,
        "is_new_account": 1
    }

# ---------------------------------------------------------------------------
# Statistiques rapides
# ---------------------------------------------------------------------------
def print_stats(conn: sqlite3.Connection):
    queries = {
        "batch_profiles (MR1)":   "SELECT COUNT(*) FROM batch_profiles",
        "features_history (MR2)": "SELECT COUNT(*) FROM features_history",
        "stream_alerts":          "SELECT COUNT(*) FROM stream_alerts",
    }
    logger.info("\n📊 Statistiques DB:")
    for name, q in queries.items():
        try:
            count = conn.execute(q).fetchone()[0]
            logger.info(f"  {name:<24}: {count:>10,}")
        except Exception:
            pass

# ---------------------------------------------------------------------------
# Point d'entrée
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="PaySim SQLite View Builder")
    parser.add_argument("--mr1", default="data/mr1_output", help="Répertoire sortie MR1")
    parser.add_argument("--mr2", default="data/mr2_output", help="Répertoire sortie MR2")
    parser.add_argument("--db",  default="data/fraud_view.db")
    args = parser.parse_args()

    conn = init_db(args.db)

    logger.info("📥 Import des sorties MapReduce...")
    n1 = import_mr1(conn, args.mr1)
    n2 = import_mr2(conn, args.mr2)

    print_stats(conn)
    conn.close()

    logger.info(f"\n✅ Vue SQLite prête: {args.db}")
    logger.info(f"   MR1: {n1:,} profils | MR2: {n2:,} fenêtres")

if __name__ == "__main__":
    main()
