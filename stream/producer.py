#!/usr/bin/env python3
"""
producer.py — Kafka Producer PaySim
=====================================
Rejoue chronologiquement le fichier test_stream.csv par step.
Publie les transactions dans le topic Kafka "paysim-transactions".

Usage:
    python stream/producer.py [--file data/processed/test_stream.csv]
                               [--topic paysim-transactions]
                               [--bootstrap-servers localhost:9092]
                               [--delay-ms 100]
                               [--batch-size 50]
"""

import argparse
import csv
import json
import logging
import os
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

try:
    from kafka import KafkaProducer
    from kafka.errors import KafkaError, NoBrokersAvailable
except ImportError:
    print("❌ kafka-python non installé. Lancez: pip install kafka-python")
    sys.exit(1)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("paysim.producer")

# ---------------------------------------------------------------------------
# Sérialisation JSON
# ---------------------------------------------------------------------------
def json_serializer(data: dict) -> bytes:
    return json.dumps(data, ensure_ascii=False).encode("utf-8")

# ---------------------------------------------------------------------------
# Chargement et groupage par step
# ---------------------------------------------------------------------------
def load_transactions_by_step(filepath: str) -> dict[int, list[dict]]:
    """
    Charge le CSV et groupe les transactions par step.
    Retourne un dict trié : {step: [transactions]}.
    """
    by_step = defaultdict(list)
    total = 0

    with open(filepath, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            try:
                step = int(row["step"])
                # Enrichissement : ajout timestamp de publication
                row["_published_at"] = datetime.now(timezone.utc).isoformat()
                row["_source"] = "test_stream"
                by_step[step].append(row)
                total += 1
            except (ValueError, KeyError):
                logger.warning(f"Ligne ignorée (step invalide): {row}")

    logger.info(f"Chargé {total} transactions sur {len(by_step)} steps")
    return dict(sorted(by_step.items()))

# ---------------------------------------------------------------------------
# Callback de confirmation
# ---------------------------------------------------------------------------
def on_send_success(record_metadata):
    logger.debug(
        f"✓ {record_metadata.topic}[{record_metadata.partition}] "
        f"offset={record_metadata.offset}"
    )

def on_send_error(exc):
    logger.error(f"✗ Erreur d'envoi: {exc}")

# ---------------------------------------------------------------------------
# Producteur principal
# ---------------------------------------------------------------------------
def run_producer(
    filepath: str,
    topic: str,
    bootstrap_servers: str,
    delay_ms: int,
    batch_size: int,
    dry_run: bool = False
):
    logger.info(f"📂 Fichier source : {filepath}")
    logger.info(f"📡 Kafka : {bootstrap_servers} → topic '{topic}'")

    # Connexion Kafka
    producer = None
    if not dry_run:
        max_retries = 5
        for attempt in range(1, max_retries + 1):
            try:
                producer = KafkaProducer(
                    bootstrap_servers=bootstrap_servers.split(","),
                    value_serializer=json_serializer,
                    acks="all",
                    retries=3,
                    max_block_ms=10_000,
                    compression_type="gzip"
                )
                logger.info("✅ Connexion Kafka établie")
                break
            except NoBrokersAvailable:
                logger.warning(f"Tentative {attempt}/{max_retries} - Kafka non disponible...")
                if attempt < max_retries:
                    time.sleep(5)
                else:
                    logger.error("❌ Impossible de se connecter à Kafka. "
                                 "Utilisez --dry-run pour tester sans Kafka.")
                    sys.exit(1)

    # Chargement des données
    by_step = load_transactions_by_step(filepath)

    total_sent  = 0
    total_steps = len(by_step)
    fraud_count = 0

    logger.info(f"🚀 Démarrage du replay ({total_steps} steps)...")

    for step_idx, (step, transactions) in enumerate(by_step.items(), start=1):
        step_fraud = sum(1 for t in transactions if int(t.get("isFraud", 0)) == 1)
        fraud_count += step_fraud

        logger.info(
            f"Step {step:4d} ({step_idx:4d}/{total_steps}) | "
            f"{len(transactions):4d} tx | {step_fraud} fraudes"
        )

        # Envoi par micro-batch
        for i in range(0, len(transactions), batch_size):
            batch = transactions[i: i + batch_size]
            for tx in batch:
                msg = {
                    "step":          int(tx["step"]),
                    "type":          tx["type"],
                    "amount":        float(tx["amount"]),
                    "nameOrig":      tx["nameOrig"],
                    "oldbalanceOrg": float(tx["oldbalanceOrg"]),
                    "newbalanceOrig":float(tx["newbalanceOrig"]),
                    "nameDest":      tx["nameDest"],
                    "oldbalanceDest":float(tx["oldbalanceDest"]),
                    "newbalanceDest":float(tx["newbalanceDest"]),
                    "isFraud":       int(tx["isFraud"]),
                    "isFlaggedFraud":int(tx["isFlaggedFraud"]),
                    "_published_at": tx["_published_at"],
                }

                if dry_run:
                    print(json.dumps(msg, indent=2))
                else:
                    producer.send(topic, value=msg) \
                            .add_callback(on_send_success) \
                            .add_errback(on_send_error)

                total_sent += 1

            if not dry_run:
                producer.flush()

        # Délai inter-step pour simuler flux temps réel
        if delay_ms > 0 and not dry_run:
            time.sleep(delay_ms / 1000.0)

    # Flush final
    if not dry_run and producer:
        producer.flush()
        producer.close()

    logger.info(f"")
    logger.info(f"{'='*50}")
    logger.info(f"  ✅ Replay terminé")
    logger.info(f"  Transactions envoyées : {total_sent:,}")
    logger.info(f"  Fraudes dans le flux  : {fraud_count:,}")
    logger.info(f"  Steps rejoués         : {total_steps}")
    logger.info(f"{'='*50}")

# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="PaySim Kafka Producer")
    parser.add_argument("--file",              default="data/processed/test_stream.csv")
    parser.add_argument("--topic",             default="paysim-transactions")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--delay-ms",          type=int, default=100)
    parser.add_argument("--batch-size",        type=int, default=50)
    parser.add_argument("--dry-run",           action="store_true",
                        help="Afficher les messages sans les envoyer")
    args = parser.parse_args()

    if not os.path.exists(args.file):
        logger.error(f"Fichier non trouvé : {args.file}")
        logger.error("Lancez d'abord: python data/split_dataset.py")
        sys.exit(1)

    run_producer(
        filepath=args.file,
        topic=args.topic,
        bootstrap_servers=args.bootstrap_servers,
        delay_ms=args.delay_ms,
        batch_size=args.batch_size,
        dry_run=args.dry_run
    )

if __name__ == "__main__":
    main()
