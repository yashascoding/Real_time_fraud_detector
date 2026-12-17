from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest, RandomForestClassifier
from sklearn.metrics import (
    average_precision_score,
    confusion_matrix,
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.model_selection import train_test_split

def train(csv_path: Path, artifact_dir: Path) -> dict:
    frame = pd.read_csv(csv_path)
    if "is_fraud" in frame.columns:
        target = "is_fraud"
    elif "fraud" in frame.columns:
        target = "fraud"
    else:
        raise ValueError("Historical data must contain an 'is_fraud' or 'fraud' label")

    frame[target] = pd.to_numeric(frame[target], errors="raise").astype(int)
    if not set(frame[target].unique()).issubset({0, 1}):
        raise ValueError("Fraud label must contain only binary 0/1 values")

    excluded = {
        target,
        "fraud",
        "fraud_pattern",
        "txn_id",
        "user_id",
        "merchant_id",
        "device_id",
        "ip_address",
    }
    feature_names = [
        column
        for column in frame.select_dtypes(include=[np.number]).columns
        if column not in excluded
    ]
    if not feature_names:
        raise ValueError("No numeric feature columns found")

    train_frame, holdout_frame = train_test_split(
        frame,
        train_size=0.70,
        random_state=42,
        stratify=frame[target],
    )
    validation_frame, test_frame = train_test_split(
        holdout_frame,
        train_size=0.50,
        random_state=42,
        stratify=holdout_frame[target],
    )

    x_train = train_frame[feature_names].fillna(0)
    y_train = train_frame[target]
    x_validation = validation_frame[feature_names].fillna(0)
    y_validation = validation_frame[target]
    x_test = test_frame[feature_names].fillna(0)
    y_test = test_frame[target]

    supervised = RandomForestClassifier(
        n_estimators=300,
        class_weight="balanced",
        max_depth=20,
        min_samples_leaf=2,
        random_state=42,
        n_jobs=1,
    )
    supervised.fit(x_train, y_train)

    validation_probabilities = supervised.predict_proba(x_validation)[:, 1]
    precision, recall, thresholds = precision_recall_curve(
        y_validation,
        validation_probabilities,
    )
    f1_values = 2 * precision * recall / (precision + recall + 1e-12)
    threshold_index = int(np.argmax(f1_values[:-1]))
    threshold = float(thresholds[threshold_index])
    test_probabilities = supervised.predict_proba(x_test)[:, 1]
    test_predictions = (test_probabilities >= threshold).astype(int)

    anomaly = IsolationForest(n_estimators=200, contamination="auto", random_state=42)
    anomaly.fit(x_train)

    artifact_dir.mkdir(parents=True, exist_ok=True)
    joblib.dump(supervised, artifact_dir / "supervised.joblib")
    joblib.dump(anomaly, artifact_dir / "anomaly.joblib")
    joblib.dump(feature_names, artifact_dir / "features.joblib")
    joblib.dump(
        {
            "target": target,
            "threshold": threshold,
            "train_rows": len(train_frame),
            "validation_rows": len(validation_frame),
            "test_rows": len(test_frame),
        },
        artifact_dir / "metadata.joblib",
    )

    split_dir = artifact_dir / "splits"
    split_dir.mkdir(parents=True, exist_ok=True)
    train_frame.to_csv(split_dir / "train.csv", index=False)
    validation_frame.to_csv(split_dir / "validation.csv", index=False)
    test_frame.to_csv(split_dir / "test.csv", index=False)

    test_confusion = confusion_matrix(y_test, test_predictions).ravel()
    tn, fp, fn, tp = (
        test_confusion.tolist()
        if len(test_confusion) == 4
        else [0, 0, 0, 0]
    )
    return {
        "train_rows": len(train_frame),
        "validation_rows": len(validation_frame),
        "test_rows": len(test_frame),
        "features": len(feature_names),
        "validation_threshold": round(threshold, 6),
        "validation_pr_auc": round(float(average_precision_score(y_validation, validation_probabilities)), 6),
        "validation_roc_auc": round(float(roc_auc_score(y_validation, validation_probabilities)), 6),
        "test_pr_auc": round(float(average_precision_score(y_test, test_probabilities)), 6),
        "test_roc_auc": round(float(roc_auc_score(y_test, test_probabilities)), 6),
        "test_precision": round(float(precision_score(y_test, test_predictions, zero_division=0)), 6),
        "test_recall": round(float(recall_score(y_test, test_predictions, zero_division=0)), 6),
        "test_f1": round(float(f1_score(y_test, test_predictions, zero_division=0)), 6),
        "test_confusion": {"tn": tn, "fp": fp, "fn": fn, "tp": tp},
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", type=Path, default=Path("backend/data/transactions.csv"))
    parser.add_argument("--artifacts", type=Path, default=Path("backend/ml/artifacts"))
    args = parser.parse_args()
    print(train(args.csv, args.artifacts))


if __name__ == "__main__":
    main()
