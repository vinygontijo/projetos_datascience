"""Evaluate decisions from one complete synthetic replay after the stream has stopped."""

import argparse
from pathlib import Path

from pyspark.sql import SparkSession
from sample import CASES


def counts(rows, threshold):
    labels = {device + "-buy": fraud for device, fraud, *_ in CASES}
    scores = {r.purchase_id: r.prior_declined_cards for r in rows}
    if len(rows) != len(labels) or scores.keys() != labels.keys():
        raise ValueError("Expected one decision per demo purchase. Check the input and watermark.")
    flagged = {key for key, n in scores.items() if n >= threshold}
    positive = {key for key in labels if labels[key]}
    return (len(flagged & positive), len(flagged - positive),
            len(positive - flagged), len(labels.keys() - (positive | flagged)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path("run"))
    args = parser.parse_args()
    session = SparkSession.builder.appName("payment-review-audit").getOrCreate()
    try:
        results = session.read.parquet(str(args.root.resolve() / "decisions")).limit(len(CASES) + 1).collect()
        print("threshold  TP  FP  FN  TN  precision  recall")
        for k in (2, 3, 4):
            tp, fp, fn, tn = counts(results, k)
            precision = f"{tp / (tp + fp):.1%}" if tp + fp else "n/a"
            print(f"{k:9}  {tp:2}  {fp:2}  {fn:2}  {tn:2}  {precision:>9}  {tp / (tp + fn):6.1%}")
    finally:
        session.stop()
