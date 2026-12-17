import pandas as pd

from producers.kafka_producer import transaction_event


def test_external_dataset_event_maps_features_without_leaking_label():
    row = pd.Series(
        {
            "txn_id": "TXN1",
            "user_id": "U1",
            "event_time": "2026-10-01 10:00:00",
            "amount": 1250.0,
            "payment_channel": "upi",
            "merchant_id": "M1",
            "device_id": "D1",
            "latitude": 19.0,
            "longitude": 72.0,
            "failed_logins_24h": 2,
            "ip_risk_score": 40.0,
            "merchant_risk_score": 20.0,
            "is_anonymised_network": 0,
            "txn_count_1h": 3,
            "amount_to_avg_ratio": 1.5,
            "failed_logins": 2,
            "is_fraud": 1,
            "fraud_pattern": 3,
        }
    )

    event = transaction_event(row)

    assert event["account_id"] == "U1"
    assert event["timestamp"] == row["event_time"]
    assert event["ip_risk_score"] == 40.0
    assert event["txn_count_1h"] == 3
    assert "is_fraud" not in event
    assert "fraud_pattern" not in event
