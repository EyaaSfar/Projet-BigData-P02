#!/usr/bin/env python3
"""
consumer.py — Kafka Consumer PaySim avec Fusion Lambda & ML Classique
=======================================================================
Architecture Lambda — Couche Rapide (Speed Layer)

Comportement minimal demandé par le Cahier des Charges P02 :
  1. Lit chaque événement rejoué chronologiquement sur "paysim-transactions".
  2. Obtient la dernière vue historique autorisée pour ce compte depuis SQLite
     (strictement step_history <= step_courant, aucune fuite future).
  3. Calcule le score ML classique (Random Forest) et évalue la règle explicable.
  4. Prend une décision selon le seuil déterminé sur validation.
  5. Journalise la traçabilité complète de l'alerte (score, step, montant, version
     du modèle, profil batch utilisé) et mesure la latence simulée (médiane, p95).

Usage:
    python stream/consumer.py [--topic paysim-transactions]
                               [--bootstrap-servers localhost:9092]
                               [--group-id paysim-consumer-group]
                               [--db data/fraud_view.db]
                               [--models ml/models]
"""

import argparse
import hashlib
import json
import logging
import os
import sqlite3
import sys
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("paysim.consumer")

# Import de la Serving Layer et du ML
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "service"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ml"))

try:
    from sqlite_view import get_latest_history, init_db
except ImportError:
    logger.error("Impossible d'importer sqlite_view.py")
    sys.exit(1)

try:
    from train import FEATURE_COLS, engineer_features
except ImportError:
    FEATURE_COLS = []
    engineer_features = None

# ---------------------------------------------------------------------------
# Chargement du modèle ML
# ---------------------------------------------------------------------------
def load_ml_pipeline(models_dir: str):
    """Charge le modèle Random Forest et les métadonnées de seuil."""
    model = None
    meta = {}
    rf_path = os.path.join(models_dir, "rf_model.pkl")
    meta_path = os.path.join(models_dir, "train_meta.json")

    if os.path.exists(rf_path):
        try:
            import joblib
            model = joblib.load(rf_path)
            logger.info(f"✓ Modèle ML chargé : {rf_path}")
        except Exception as e:
            logger.warning(f"Impossible de charger le modèle ML : {e}")

    if os.path.exists(meta_path):
        try:
            with open(meta_path, "r", encoding="utf-8") as f:
                meta = json.load(f)
            opt_th = meta.get("optimal_thresholds", {}).get(
                "random_forest", meta.get("default_threshold", 0.9683)
            )
            logger.info(f"✓ Métadonnées ML chargées (seuil optimal={opt_th})")
        except Exception as e:
            logger.warning(f"Impossible de lire les métadonnées : {e}")

    return model, meta

# ---------------------------------------------------------------------------
# Évaluation d'une transaction avec Fusion Lambda
# ---------------------------------------------------------------------------
def evaluate_transaction(
    msg: dict,
    conn: sqlite3.Connection,
    model: Any,
    meta: dict
) -> Tuple[bool, float, List[str], Dict[str, Any], float]:
    """
    Évalue une transaction en associant la vue batch et le modèle ML.
    Retourne : (is_alert, score_ml, rules_triggered, history_info, latency_ms)
    """
    t_start = time.perf_counter()

    step    = int(msg.get("step", 0))
    amount  = float(msg.get("amount", 0.0))
    tx_type = str(msg.get("type", "")).upper()
    account = str(msg.get("nameOrig", ""))

    # 1. Consultation vue batch SQLite (Anti-fuite stricte : step_history <= step)
    hist = get_latest_history(conn, account, current_step=step)

    # 2. Règle heuristique explicable de référence (Baseline métier)
    rules_triggered = []
    heuristic_alert = False

    # Règle 1 : Montant élevé sur type à risque
    if amount > 200_000.0 and tx_type in ("TRANSFER", "CASH_OUT"):
        rules_triggered.append("R1_HIGH_AMOUNT_RISKY_TYPE")
        heuristic_alert = True

    # Règle 2 : Déviation anormale par rapport au passé historique
    if hist["count_past"] > 0 and hist["mean_past"] > 0:
        if amount > 5.0 * hist["mean_past"] and tx_type in ("TRANSFER", "CASH_OUT"):
            rules_triggered.append("R2_EXCEEDS_HISTORICAL_AVG")
            heuristic_alert = True

    # Règle 3 : Activité anormale sur 24h passées (MR2)
    if hist["count_24"] > 10 or hist["sum_24"] > 500_000.0:
        rules_triggered.append("R3_HIGH_24H_ACTIVITY")
        heuristic_alert = True

    # Règle 4 : Nouveau compte effectuant un transfert massif
    if hist["is_new_account"] == 1 and amount > 250_000.0 and tx_type == "TRANSFER":
        rules_triggered.append("R4_NEW_ACCOUNT_LARGE_TRANSFER")
        heuristic_alert = True

    # 3. Scoring Machine Learning classique
    score_ml = 0.0
    if model is not None and engineer_features is not None:
        row_dict = {
            "step":      step,
            "amount":    amount,
            "type":      tx_type,
            "nameOrig":  account,
            "has_history":   hist["has_history"],
            "count_past":    hist["count_past"],
            "mean_past":     hist["mean_past"],
            "count_24":      hist["count_24"],
            "sum_24":        hist["sum_24"],
            "mean_24":       hist["mean_24"],
            "tc_rate_24":    hist["tc_rate_24"],
            "is_new_account": hist["is_new_account"]
        }
        df_row = pd.DataFrame([row_dict])
        feat = engineer_features(df_row)
        try:
            score_ml = float(model.predict_proba(feat)[:, 1][0])
        except Exception:
            score_ml = 0.0

    # 4. Décision d'alerte selon seuil optimal validé (F1-max)
    threshold = meta.get("optimal_thresholds", {}).get(
        "random_forest", meta.get("default_threshold", 0.9683)
    )
    ml_alert = (score_ml >= threshold)
    if ml_alert:
        rules_triggered.append(f"ML_SCORE_{score_ml:.2f}")

    is_alert = ml_alert or heuristic_alert
    confidence = max(score_ml, 0.70 if heuristic_alert else 0.0)

    t_end = time.perf_counter()
    latency_ms = (t_end - t_start) * 1000.0

    return is_alert, score_ml, rules_triggered, hist, latency_ms

# ---------------------------------------------------------------------------
# Insertion de l'alerte traçable
# ---------------------------------------------------------------------------
def insert_alert(
    conn: sqlite3.Connection,
    msg: dict,
    score_ml: float,
    rules: List[str],
    confidence: float,
    hist: dict,
    latency_ms: float
):
    raw = json.dumps(msg, sort_keys=True)
    alert_id = hashlib.sha256(raw.encode()).hexdigest()[:16]

    try:
        conn.execute("""
            INSERT OR IGNORE INTO stream_alerts
            (alert_id, step, account_id, dest_id, amount, tx_type,
             score_ml, heuristic_alert, rule_triggered, confidence,
             model_version, batch_version, is_fraud_label,
             latency_ms, detected_at, raw_message)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            alert_id,
            int(msg.get("step", 0)),
            msg.get("nameOrig", ""),
            msg.get("nameDest", ""),
            float(msg.get("amount", 0.0)),
            msg.get("type", ""),
            score_ml,
            1 if any(r.startswith("R") for r in rules) else 0,
            ",".join(rules),
            confidence,
            "RandomForest_v1.0",
            f"MR2_step_{hist.get('batch_step', 0)}_{hist.get('record_type', 'NONE')}",
            int(msg.get("isFraud", 0)),
            latency_ms,
            datetime.now(timezone.utc).isoformat(),
            raw[:500]
        ))
        conn.commit()
    except Exception as e:
        logger.error(f"Erreur d'insertion alerte : {e}")

# ---------------------------------------------------------------------------
# Boucle de Consommation Kafka
# ---------------------------------------------------------------------------
def run_consumer(
    topic: str,
    bootstrap_servers: str,
    group_id: str,
    db_path: str,
    models_dir: str,
    max_messages: int = 0
):
    try:
        from kafka import KafkaConsumer
        from kafka.errors import NoBrokersAvailable
    except ImportError:
        logger.error("kafka-python non disponible.")
        sys.exit(1)

    conn = init_db(db_path)
    model, meta = load_ml_pipeline(models_dir)

    logger.info(f"📡 Connexion Kafka : {bootstrap_servers} | Topic : {topic}")

    consumer = None
    max_retries = 5
    for attempt in range(1, max_retries + 1):
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap_servers.split(","),
                group_id=group_id,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                consumer_timeout_ms=10_000,
                max_poll_records=100
            )
            logger.info("✅ Consommateur Kafka connecté avec succès")
            break
        except NoBrokersAvailable:
            logger.warning(f"Tentative {attempt}/{max_retries} : Broker Kafka non joignable...")
            if attempt < max_retries:
                time.sleep(3)
            else:
                logger.error("❌ Impossible de joindre Kafka. Vérifiez que Kafka est démarré.")
                sys.exit(1)

    total_processed = 0
    total_alerts    = 0
    no_history_count = 0
    latencies = []

    logger.info("🔍 Démarrage du traitement des flux de transactions...")

    try:
        for message in consumer:
            msg = message.value
            total_processed += 1

            is_alert, score_ml, rules, hist, lat_ms = evaluate_transaction(msg, conn, model, meta)
            latencies.append(lat_ms)
            if hist.get("is_new_account", 1) == 1:
                no_history_count += 1

            if is_alert:
                total_alerts += 1
                insert_alert(conn, msg, score_ml, rules, max(score_ml, 0.70), hist, lat_ms)
                logger.warning(
                    f"🚨 ALERTE #{total_alerts} | step={msg.get('step')} | "
                    f"compte={msg.get('nameOrig')} | mt={float(msg.get('amount',0)):,.0f} | "
                    f"score_ml={score_ml:.3f} | motif={','.join(rules)} | "
                    f"lat={lat_ms:.2f}ms | isFraud={msg.get('isFraud')}"
                )
            else:
                if total_processed % 500 == 0:
                    med_lat = float(np.median(latencies[-500:]))
                    p95_lat = float(np.percentile(latencies[-500:], 95))
                    logger.info(
                        f"  Traitées: {total_processed:,} | Alertes: {total_alerts:,} | "
                        f"Sans historique: {no_history_count:,} | "
                        f"Latence med={med_lat:.2f}ms, p95={p95_lat:.2f}ms"
                    )

            if max_messages > 0 and total_processed >= max_messages:
                logger.info(f"Limite atteinte : {max_messages} transactions.")
                break

    except KeyboardInterrupt:
        logger.info("Arrêt utilisateur du consommateur.")
    finally:
        if consumer:
            consumer.close()
        conn.close()

    # Rapport final de performance
    if latencies:
        med_lat = float(np.median(latencies))
        p95_lat = float(np.percentile(latencies, 95))
    else:
        med_lat, p95_lat = 0.0, 0.0

    pct_no_hist = (100.0 * no_history_count / max(total_processed, 1))

    logger.info("\n" + "="*60)
    logger.info("  📊 STATISTIQUES FINALES DE REJEU KAFKA")
    logger.info(f"  Transactions traitées : {total_processed:,}")
    logger.info(f"  Alertes émises        : {total_alerts:,} ({100*total_alerts/max(total_processed,1):.2f}%)")
    logger.info(f"  Événements sans profil: {no_history_count:,} ({pct_no_hist:.1f}%)")
    logger.info(f"  Latence simulée       : médiane = {med_lat:.2f} ms | p95 = {p95_lat:.2f} ms")
    logger.info("="*60)

# ---------------------------------------------------------------------------
# Point d'entrée
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="PaySim Kafka Consumer (Lambda Fusion)")
    parser.add_argument("--topic",             default="paysim-transactions")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--group-id",          default="paysim-consumer-group")
    parser.add_argument("--db",                default="data/fraud_view.db")
    parser.add_argument("--models",            default="ml/models")
    parser.add_argument("--max-messages",      type=int, default=0)
    args = parser.parse_args()

    run_consumer(
        topic=args.topic,
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group_id,
        db_path=args.db,
        models_dir=args.models,
        max_messages=args.max_messages
    )

if __name__ == "__main__":
    main()
