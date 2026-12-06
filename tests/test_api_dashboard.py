#!/usr/bin/env python3
"""
test_api_dashboard.py — Tests des endpoints dashboard dans service/api.py
===========================================================================
Teste :
  - GET  /dashboard/summary
  - POST /simulate
  - GET  /alerts/{alert_id}/pv

Usage:
    pytest tests/test_api_dashboard.py -v
"""

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "service"))

from sqlite_view import init_db

fastapi = pytest.importorskip("fastapi", reason="fastapi non installé dans cet environnement")
httpx = pytest.importorskip("httpx", reason="httpx non installé pour TestClient")

from fastapi.testclient import TestClient  # noqa: E402
import api as api_module  # noqa: E402


@pytest.fixture
def populated_db(tmp_path, monkeypatch):
    """Crée une base SQLite temporaire peuplée pour tester les endpoints dashboard."""
    db_file = tmp_path / "test_fraud_view.db"
    conn = init_db(str(db_file))

    # Batch profiles MR1 (step 3 -> 03h, step 15 -> 15h)
    conn.executemany(
        """
        INSERT INTO batch_profiles
        (account_id, step, tx_count, sum_amount, avg_amount, max_amount,
         cash_in, cash_out, debit, payment, transfer)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            ("C1000000639", 3, 2, 10000.0, 5000.0, 6000.0, 0, 1, 0, 1, 0),
            ("C1000001337", 15, 3, 9000.0, 3000.0, 4000.0, 1, 0, 0, 2, 0),
        ],
    )

    # Features history MR2 (inclut un step futur 50 pour vérifier l'anti-fuite sur le PV)
    conn.executemany(
        """
        INSERT INTO features_history
        (account_id, step, record_type, window_status, count_past, sum_past, mean_past,
         count_24, sum_24, mean_24, tc_rate_24, cash_out_24, transfer_24)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            ("C1000000639", 27, "FEATURE", "OK", 4, 18000.0, 4500.0, 2, 9000.0, 4500.0, 0.5, 1, 0),
            ("C1000000639", 50, "SNAPSHOT", "OK", 10, 999999.0, 99999.9, 5, 500000.0, 100000.0, 1.0, 2, 3),
        ],
    )

    # Alertes streaming (step 27 -> 03h, step 15 -> 15h, step 10 -> 10h)
    conn.executemany(
        """
        INSERT INTO stream_alerts
        (alert_id, step, account_id, dest_id, amount, tx_type,
         score_ml, heuristic_alert, rule_triggered, confidence,
         model_version, batch_version, is_fraud_label, latency_ms, detected_at, raw_message)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                "alert-001", 27, "C1000000639", "C9876543210", 244486.46, "CASH_OUT",
                0.948, 1, "R1_HIGH_AMOUNT_RISKY_TYPE,R2_EXCEEDS_HISTORICAL_AVG", 0.948,
                "RandomForest_v1.0", "MR2_step_27_FEATURE", 1, 38.5, "2026-11-28T03:00:00Z", "{}"
            ),
            (
                "alert-002", 15, "C1000001337", "C1122334455", 120000.0, "TRANSFER",
                0.72, 1, "R2_EXCEEDS_HISTORICAL_AVG", 0.72,
                "RandomForest_v1.0", "MR2_step_15_FEATURE", 1, 22.0, "2026-11-28T15:00:00Z", "{}"
            ),
            (
                "alert-003", 10, "C9999999999", "M1234567890", 15000.0, "PAYMENT",
                0.55, 0, "ML_SCORE_0.55", 0.55,
                "RandomForest_v1.0", "MR2_step_0_NONE", 0, 18.0, "2026-11-28T10:00:00Z", "{}"
            ),
        ],
    )
    conn.commit()
    conn.close()

    monkeypatch.setattr(api_module, "DB_PATH", str(db_file))
    return db_file


@pytest.fixture
def empty_db(tmp_path, monkeypatch):
    """Base SQLite initialisée mais vide."""
    db_file = tmp_path / "empty_fraud_view.db"
    conn = init_db(str(db_file))
    conn.close()
    monkeypatch.setattr(api_module, "DB_PATH", str(db_file))
    return db_file


@pytest.fixture
def client():
    return TestClient(api_module.app)


class TestDashboardSummary:
    def test_summary_populated(self, client, populated_db):
        resp = client.get("/dashboard/summary")
        assert resp.status_code == 200
        data = resp.json()

        kpis = data["kpis"]
        assert kpis["total_tx_volume"] == 5
        assert kpis["total_amount_volume"] == pytest.approx(19000.0)
        assert kpis["unique_accounts"] == 2
        assert kpis["total_alerts"] == 3
        assert kpis["saved_amount"] == pytest.approx(379486.46)
        assert kpis["latency_ms"]["min"] == pytest.approx(18.0)
        assert kpis["latency_ms"]["max"] == pytest.approx(38.5)

        by_type = {item["tx_type"]: item for item in data["by_tx_type"]}
        assert by_type["CASH_OUT"]["alert_count"] == 1
        assert by_type["TRANSFER"]["alert_count"] == 1
        assert by_type["PAYMENT"]["batch_tx_count"] == 3

        buckets = data["amount_buckets"]
        assert buckets["large_gt_200k"]["count"] == 1
        assert buckets["medium_50k_200k"]["count"] == 1
        assert buckets["small_lt_50k"]["count"] == 1

        hourly = data["hourly_series"]
        assert len(hourly) == 24
        assert hourly[3]["is_night_window"] is True
        assert hourly[3]["alert_count"] == 1
        assert hourly[3]["batch_tx_count"] == 2
        assert hourly[15]["alert_count"] == 1
        assert hourly[15]["is_night_window"] is False

    def test_summary_empty_db(self, client, empty_db):
        resp = client.get("/dashboard/summary")
        assert resp.status_code == 200
        data = resp.json()
        assert data["kpis"]["total_alerts"] == 0
        assert data["kpis"]["saved_amount"] == 0.0
        assert len(data["hourly_series"]) == 24


class TestSimulateEndpoint:
    def test_simulate_high_risk_blocked(self, client):
        resp = client.post(
            "/simulate",
            json={
                "tx_type": "TRANSFER",
                "amount": 890000.0,
                "mean_past": 10000.0,
                "hour": 3,
                "mode": "hybrid",
            },
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["decision"] == "BLOCKED"
        assert data["risk_percent"] >= 50.0
        assert "R1_HIGH_AMOUNT_RISKY_TYPE" in data["rules_triggered"]
        assert "R2_EXCEEDS_HISTORICAL_AVG" in data["rules_triggered"]

    def test_simulate_low_risk_approved(self, client):
        resp = client.post(
            "/simulate",
            json={
                "tx_type": "PAYMENT",
                "amount": 120.0,
                "mean_past": 3000.0,
                "hour": 15,
                "mode": "heuristic",
            },
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["decision"] == "APPROVED"
        assert data["risk_percent"] < 50.0
        assert data["rules_triggered"] == []

    def test_simulate_with_account_enrichment(self, client, populated_db):
        resp = client.post(
            "/simulate",
            json={
                "tx_type": "CASH_OUT",
                "amount": 250000.0,
                "mean_past": 0.0,
                "hour": 3,
                "account_id": "C1000000639",
                "mode": "heuristic",
            },
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["account_enriched"] is True
        assert data["decision"] == "BLOCKED"

    def test_simulate_invalid_tx_type(self, client):
        resp = client.post(
            "/simulate",
            json={"tx_type": "CRYPTO", "amount": 100.0, "mean_past": 50.0, "hour": 12},
        )
        assert resp.status_code == 422


class TestAlertPVEndpoint:
    def test_alert_pv_found_no_future_leak(self, client, populated_db):
        resp = client.get("/alerts/alert-001/pv")
        assert resp.status_code == 200
        data = resp.json()

        assert data["reference"] == "alert-001-SUSPENSION-FRAUDE"
        assert data["account_id"] == "C1000000639"
        assert data["dest_id"] == "C9876543210"
        assert data["amount"] == pytest.approx(244486.46)
        assert data["hour_of_day"] == 3
        assert data["is_night_window"] is True
        # Vérifie l'anti-fuite : doit prendre step=27 (mean_past=4500), pas step=50 (mean_past=99999.9)
        assert data["account_history"]["mean_past"] == pytest.approx(4500.0)
        assert data["account_history"]["count_past"] == 4
        assert len(data["criteria"]) == 3
        assert len(data["instructions"]) == 4

    def test_alert_pv_not_found(self, client, populated_db):
        resp = client.get("/alerts/unknown-id/pv")
        assert resp.status_code == 404


class TestDashboardHTMLRoute:
    def test_root_serves_dashboard_html(self, client):
        resp = client.get("/")
        assert resp.status_code == 200
        assert "text/html" in resp.headers.get("content-type", "")
        assert "Direction Générale" in resp.text

    def test_dashboard_alias_serves_html(self, client):
        resp = client.get("/dashboard")
        assert resp.status_code == 200
        assert "text/html" in resp.headers.get("content-type", "")
        assert "Direction Générale" in resp.text

