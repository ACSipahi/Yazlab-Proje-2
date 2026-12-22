"""Kafka (traffic-raw) -> Spark Structured Streaming -> ClickHouse (traffic.metrics).

Simülasyon zamanına göre 30 saniyelik pencerelerde, her kavşak için
ortalama kuyruk, bekleme, hız ve doluluk hesaplar.
"""
import base64
import json
import os
import urllib.parse
import urllib.request
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType)

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC = os.environ.get("KAFKA_TOPIC", "traffic-raw")
CH_URL = os.environ.get("CLICKHOUSE_URL", "http://clickhouse:8123")
CH_USER = os.environ.get("CLICKHOUSE_USER", "traffic")
CH_PASS = os.environ.get("CLICKHOUSE_PASSWORD", "traffic")
WINDOW = os.environ.get("WINDOW", "30 seconds")

SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("scenario", StringType()),
    StructField("mode", StringType()),
    StructField("seed", IntegerType()),
    StructField("junction", StringType()),
    StructField("sim_time", DoubleType()),
    StructField("ts", DoubleType()),
    StructField("queue", DoubleType()),
    StructField("waiting", DoubleType()),
    StructField("speed", DoubleType()),
    StructField("occupancy", DoubleType()),
    StructField("vehicles", IntegerType()),
])


def aggregate(df):
    """Ham ölçümlerden pencere ortalamalarını üretir."""
    # sim_time (sn) zaman damgası gibi kullanılır, pencereler simülasyon zamanına göre
    df = df.withColumn("sim_ts", F.col("sim_time").cast("timestamp"))
    return (df.groupBy("run_id", "junction", F.window("sim_ts", WINDOW))
              .agg(F.avg("queue").alias("queue"),
                   F.avg("waiting").alias("waiting"),
                   F.avg("speed").alias("speed"),
                   F.avg("occupancy").alias("occupancy"),
                   F.max("ts").alias("produced_ts"))
              .select("run_id", "junction",
                      F.col("window.start").cast("double").alias("window_start"),
                      F.col("window.end").cast("double").alias("window_end"),
                      "queue", "waiting", "speed", "occupancy",
                      "produced_ts"))


def to_clickhouse(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return
    lines = []
    for r in rows:
        lines.append(json.dumps({
            "run_id": r["run_id"],
            "junction": r["junction"],
            "window_start": r["window_start"],
            "window_end": r["window_end"],
            "queue": r["queue"],
            "waiting": r["waiting"],
            "speed": r["speed"],
            "occupancy": r["occupancy"],
            "produced_at": datetime.fromtimestamp(r["produced_ts"], timezone.utc)
                           .strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
        }))
    query = "INSERT INTO traffic.metrics (run_id, junction, window_start, " \
            "window_end, queue, waiting, speed, occupancy, produced_at) FORMAT JSONEachRow"
    url = f"{CH_URL}/?query={urllib.parse.quote(query)}"
    req = urllib.request.Request(url, data="\n".join(lines).encode(), method="POST")
    token = base64.b64encode(f"{CH_USER}:{CH_PASS}".encode()).decode()
    req.add_header("Authorization", f"Basic {token}")
    urllib.request.urlopen(req, timeout=30).read()
    print(f"batch {batch_id}: {len(rows)} satır ClickHouse'a yazıldı", flush=True)


def main():
    spark = (SparkSession.builder.appName("traffic-stream")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", TOPIC)
           .option("startingOffsets", "earliest")
           .load())
    parsed = (raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("m"))
                 .select("m.*"))

    query = (aggregate(parsed).writeStream
             .outputMode("update")
             .foreachBatch(to_clickhouse)
             .option("checkpointLocation", "/tmp/checkpoint")
             .trigger(processingTime="1 seconds")
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()