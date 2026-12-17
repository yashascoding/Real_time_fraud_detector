from pathlib import Path
from unittest.mock import MagicMock, patch

from storage.hdfs_writer import write_scored_batch
from storage.mongo_writer import MongoAlertWriter


def test_hdfs_writer_creates_partition(tmp_path):
    events = [{
        "txn_id": "T1",
        "timestamp": "2026-01-01T10:00:00Z",
        "risk_level": "High Risk",
    }]
    root = write_scored_batch(events, tmp_path)
    assert (root / "date=2026-01-01" / "scored.parquet").exists()


def test_mongo_alert_retention_uses_ingestion_time():
    client = MagicMock()
    collection = client.__getitem__.return_value.__getitem__.return_value
    collection.index_information.return_value = {
        "timestamp_1": {
            "key": [("timestamp", 1)],
            "expireAfterSeconds": 60 * 60 * 24 * 30,
        }
    }

    with patch("storage.mongo_writer.MongoClient", return_value=client):
        writer = MongoAlertWriter()
        writer.write({
            "txn_id": "T1",
            "timestamp": "2026-10-01T10:00:00Z",
            "risk_level": "High Risk",
        })

    collection.drop_index.assert_called_once_with("timestamp_1")
    collection.create_index.assert_any_call(
        "ingested_at", expireAfterSeconds=60 * 60 * 24 * 30
    )
    update = collection.update_one.call_args.args[1]
    assert update["$setOnInsert"]["ingested_at"] is not None
