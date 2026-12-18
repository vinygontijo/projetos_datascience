# Real-time payment fraud detection

**When do repeated payment failures deserve a closer look?** Four declines on one card could mean a customer is retrying checkout. Four different cards on one device tell a different story.

This portfolio demo uses Kafka and PySpark Structured Streaming to generate a **post-payment review queue** from synthetic events. It logs the reason for each decision. It never blocks a payment. The labels and thresholds are illustrative.

## How it works

1. [The generator](sample.py) emits USD amounts in integer cents, UTC timestamps and fictional device and card tokens. There are no real customer identifiers. Only the offline evaluation uses labels.
2. [The detector](detector.py) parses either Kafka values or local JSON lines through the same Spark expressions. Each device has a separate five-minute window aligned to UTC.
3. For the earliest approval of at least $300 in each window, Spark counts distinct card tokens with a decline of $5 or less **strictly before** that approval. Three or more tokens trigger review. Equal timestamps do not establish prior activity. A retry on the same token counts once.
4. Spark appends one row per qualifying device-window to Parquet, including the purchase ID, amount, window start, card count and review flag. Separate checkpoints allow the query to resume. Output excludes the card tokens.

A two-minute watermark allows late events. A window closes once the watermark passes its end. With steady traffic the wait can approach seven minutes plus processing time. An idle stream can wait longer. The sample includes a later ordinary purchase to advance event time.

## What changes at a different threshold?

[The evaluator](evaluate.py) compares the flagged purchases with eight deliberately chosen scenarios, four labeled fraudulent. The same decisions can be evaluated at several thresholds without rerunning the stream.

| Declined cards | Reviews | True positives | False positives | Misses | Precision | Recall |
|---:|---:|---:|---:|---:|---:|---:|
| 2+ | 5 | 3 | 2 | 1 | 60.0% | 75.0% |
| 3+ | 3 | 2 | 1 | 2 | 66.7% | 50.0% |
| 4+ | 1 | 1 | 0 | 3 | 100.0% | 25.0% |

At three cards, the `family` case triggers a false alert because multiple legitimate customers share a device. Raising the threshold to four also loses a true case. The `boundary` case escapes every threshold because the declines and the purchase fall on opposite sides of 12:05 UTC. A useful next experiment would compare sliding windows and deduplicate alerts by purchase ID.

These counts explain a design trade-off. They cannot estimate accuracy on real traffic.

## Run a deterministic local replay

Use Linux or macOS with Python 3.12 and Java 17 or 21. Run the commands from this directory. No broker or cloud account is required.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest -v test_replay
python sample.py
spark-submit --master 'local[2]' --conf spark.sql.shuffle.partitions=2 detector.py
spark-submit --master 'local[2]' evaluate.py
```

The [integration test](test_replay.py) runs actual Spark micro-batches. It checks duplicate delivery, out-of-order timestamps, retries, the window boundary and recovery with a late record after restart. The evaluator rejects a partial or duplicated replay. To repeat the CLI demo, give all three scripts a new directory with `--root run-2`.

## Optional Kafka replay

This path requires Docker, a local port 9092 and Maven access for Spark's Kafka connector. In the same activated environment, start the broker and wait for startup before creating the topic. Use a fresh broker and output directory for each experiment.

```bash
docker run --rm -d --name payment-demo -p 127.0.0.1:9092:9092 apache/kafka:4.0.1
docker exec payment-demo /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic synthetic-payments --partitions 1 --replication-factor 1
python sample.py --brokers localhost:9092
spark-submit --master 'local[2]' --conf spark.sql.shuffle.partitions=2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
  detector.py --brokers localhost:9092 --root run-kafka
```

The query starts at the earliest available offset for a fresh checkpoint. When two batches have committed (`run-kafka/checkpoint/commits/1` exists), stop it with Ctrl+C and inspect the results.

```bash
spark-submit --master 'local[2]' evaluate.py --root run-kafka
docker stop payment-demo
```

## Limits and a Databricks extension

Only the first qualifying approval per window is scored. Hot devices can accumulate large sets of timestamps and tokens. Invalid rows are filtered, with no quarantine or operational alerts. These are deliberate simplifications for a small demonstration.

On Databricks, reuse `decisions(events)` with a streaming table matching `SCHEMA`, append the output to a Delta table and assign its own durable checkpoint. Keep ingestion and scoring checkpoints separate. The local demo runs independently of Databricks.
