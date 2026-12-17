"""Replay generated transactions and synthetic companion events to Kafka."""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from features.feature_engineering import engineer_offline_features

try:
    from confluent_kafka import Producer
except ImportError:
    Producer = None


TOPIC = "transactions"


def utc_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def transaction_event(row: pd.Series) -> dict:
    external = "is_fraud" in row.index
    event = {
        "txn_id": str(row["txn_id"]),
        "account_id": str(row["account_id"] if "account_id" in row.index else row["user_id"]),
        "amount": float(row["amount"]),
        "currency": str(row["currency"] if "currency" in row.index else "INR"),
        "timestamp": str(row["event_time"]) if external else utc_timestamp(),
        "merchant_id": str(row["merchant_id"]),
        "channel": str(row["channel"] if "channel" in row.index else row["payment_channel"]),
        "device_id": str(row["device_id"]),
        "lat": float(row["lat"] if "lat" in row.index else row["latitude"]),
        "lon": float(row["lon"] if "lon" in row.index else row["longitude"]),
        "is_new_device": bool(row["is_new_device"]) if "is_new_device" in row.index else False,
        "failed_logins": int(row["failed_logins"] if "failed_logins" in row.index else row["failed_logins_24h"]),
        "ip_reputation": float(row["ip_reputation"] if "ip_reputation" in row.index else row["ip_risk_score"] / 100),
        "vpn_flag": bool(row["vpn_flag"] if "vpn_flag" in row.index else row["is_anonymised_network"]),
        "blacklisted_ip": bool(row["blacklisted_ip"] if "blacklisted_ip" in row.index else False),
        "merchant_risk": float(row["merchant_risk"] if "merchant_risk" in row.index else row["merchant_risk_score"] / 100),
        "amount_to_account_avg": float(row.get("amount_to_account_avg", 1)),
        "txn_count_60m": int(row["txn_count_60m"] if "txn_count_60m" in row.index else row["txn_count_1h"]),
        "failed_logins_before_txn": int(row.get("failed_logins", 0)),
    }
    if external:
        for column in row.index:
            value = row[column]
            if (
                column not in event
                and column not in {
                    "fraud",
                    "is_fraud",
                    "fraud_pattern",
                    "target",
                    "label",
                }
                and pd.api.types.is_number(value)
            ):
                event[column] = float(value) if isinstance(value, float) or pd.api.types.is_float(value) else int(value)
    return event


def replay(
    csv_path: Path,
    bootstrap: str,
    count: int,
    speed: float,
    offset: int = 0,
) -> None:
    if Producer is None:
        raise RuntimeError("confluent-kafka is not installed")
    if offset < 0:
        raise ValueError("offset must be zero or greater")
    frame = pd.read_csv(csv_path)
    if "is_fraud" in frame.columns:
        frame["account_id"] = frame["user_id"]
        frame["timestamp"] = pd.to_datetime(frame["event_time"], errors="coerce")
        frame["amount_to_account_avg"] = frame["amount_to_avg_ratio"]
        frame["txn_count_60m"] = frame["txn_count_1h"]
        frame["failed_logins"] = frame["failed_logins_24h"]
        frame["ip_reputation"] = frame["ip_risk_score"] / 100
        frame["vpn_flag"] = frame["is_anonymised_network"].astype(bool)
        frame["merchant_risk"] = frame["merchant_risk_score"] / 100
        frame["failed_logins_before_txn"] = frame["failed_logins_24h"]
        frame["merchant_risk"] = frame["merchant_risk_score"] / 100
    else:
        frame = engineer_offline_features(frame)
    producer = Producer({"bootstrap.servers": bootstrap})
    rows = frame.iloc[offset : offset + count].to_dict("records")

    for index, row in enumerate(rows, start=1):
        event = transaction_event(pd.Series(row))
        producer.produce(
            TOPIC,
            key=event["account_id"].encode("utf-8"),
            value=json.dumps(event).encode("utf-8"),
        )
        if index % 100 == 0:
            producer.flush()
        time.sleep(1.0 / max(speed, 0.01))
    producer.flush()
    companion_events(bootstrap, min(count, 1000))


def companion_events(bootstrap: str, count: int) -> None:
    """Publish device, location, behaviour and network examples for manual checkpoints."""
    if Producer is None:
        raise RuntimeError("confluent-kafka is not installed")
    producer = Producer({"bootstrap.servers": bootstrap})
    for index in range(count):
        account = f"A{random.randint(0, 499):04d}"
        txid = f"T{uuid.uuid4().hex[:8]}"
        events = [
            ("device-events", {"device_id": f"D{random.randint(0, 699):04d}", "account_id": account, "os": "Android", "is_new_device": random.random() < 0.1, "timestamp": utc_timestamp()}),
            ("location-events", {"account_id": account, "txn_id": txid, "lat": random.uniform(-60, 60), "lon": random.uniform(-180, 180), "ip_country": random.choice(["US", "IN", "GB"]), "city": "Synthetic", "timestamp": utc_timestamp()}),
            ("behaviour-logs", {"account_id": account, "txn_id": txid, "session_length": random.uniform(10, 1200), "failed_logins": random.randint(0, 5), "typing_speed": random.uniform(0.2, 1.5), "timestamp": utc_timestamp()}),
            ("network-events", {"account_id": account, "txn_id": txid, "ip_reputation": round(random.random(), 3), "vpn_flag": random.random() < 0.1, "blacklisted_ip": random.random() < 0.02, "timestamp": utc_timestamp()}),
        ]
        for topic, event in events:
            producer.produce(topic, key=account.encode(), value=json.dumps(event).encode())
    producer.flush()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--csv", type=Path, default=Path("backend/data/transactions.csv"))
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--speed", type=float, default=10.0)
    parser.add_argument(
        "--offset",
        type=int,
        default=0,
        help="zero-based row to start from in the CSV (useful for sending a later chunk)",
    )
    args = parser.parse_args()
    replay(args.csv, args.bootstrap, args.count, args.speed, args.offset)


if __name__ == "__main__":
    main()
