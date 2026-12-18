"""One event-time risk decision per device and five-minute window."""

import argparse
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

SCHEMA = """event_id STRING, device_id STRING, card_token STRING,
            event_time TIMESTAMP, status STRING, amount_cents LONG"""
TOPIC = "synthetic-payments"


def decisions(events):
    valid = events.where(
        (F.length("device_id") > 0)
        & (F.length("event_id") > 0)
        & (F.length("card_token") > 0)
        & F.col("event_time").isNotNull()
        & F.col("status").isin("approved", "declined")
        & (F.col("amount_cents") > 0)
    )
    small = (F.col("status") == "declined") & (F.col("amount_cents") <= 500)
    large = (F.col("status") == "approved") & (F.col("amount_cents") >= 30000)
    # Min on a struct orders by event time, then event ID for ties.
    grouped = (
        valid.withWatermark("event_time", "2 minutes")
        .groupBy("device_id", F.window("event_time", "5 minutes"))
        .agg(
            F.min(F.when(large, F.struct("event_time", "event_id", "amount_cents"))).alias("purchase"),
            F.collect_set(F.when(small, F.struct("event_time", "card_token"))).alias("attempts"),
        )
        .where("purchase IS NOT NULL")
    )
    earlier = F.filter("attempts", lambda a: a.event_time < F.col("purchase.event_time"))
    cards = F.array_distinct(F.transform(earlier, lambda a: a.card_token))
    return grouped.select(
        "device_id",
        F.col("window.start").alias("window_start"),
        F.col("purchase.event_id").alias("purchase_id"),
        F.col("purchase.amount_cents").alias("amount_cents"),
        F.size(cards).alias("prior_declined_cards"),
    ).withColumn("review", F.col("prior_declined_cards") >= 3)


def source(spark, brokers, directory):
    if brokers:
        records = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", brokers)
            .option("subscribe", TOPIC)
            .option("startingOffsets", "earliest")
            .load()
        )
    else:
        records = spark.readStream.text(str(directory))
    return records.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("p")).select("p.*")


def run(spark, root, brokers=None):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    events = source(spark, brokers, root / "input")
    writer = (
        decisions(events).writeStream.format("parquet")
        .outputMode("append")
        .option("path", str(root / "decisions"))
        .option("checkpointLocation", str(root / "checkpoint"))
    )
    if not brokers:
        writer = writer.trigger(availableNow=True)
    return writer.start()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path("run"))
    parser.add_argument("--brokers", help="Kafka hosts. Omit to replay local JSON lines.")
    args = parser.parse_args()
    session = SparkSession.builder.appName("payment-review").getOrCreate()
    try:
        run(session, args.root.resolve(), args.brokers).awaitTermination()
    finally:
        session.stop()
