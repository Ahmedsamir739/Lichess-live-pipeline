import os
import sqlite3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

DB = "/home/bigdata/Desktop/chess_metrics.db"
os.makedirs("/tmp/spark_checkpoints", exist_ok=True)

con = sqlite3.connect(DB, timeout=30)
con.execute("""CREATE TABLE IF NOT EXISTS metrics (
    window_start TEXT PRIMARY KEY,
    moves INTEGER, avg_clock REAL, min_clock INTEGER,
    avg_pieces REAL, new_games INTEGER)""")
con.commit()
con.close()

spark = (SparkSession.builder.appName("chess-metrics")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("t", StringType()),
    StructField("d", StructType([
        StructField("fen", StringType()),
        StructField("lm", StringType()),
        StructField("wc", IntegerType()),
        StructField("bc", IntegerType()),
    ])),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "localhost:9092")
       .option("subscribe", "pipeline")
       .option("startingOffsets", "latest")
       .load())

events = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
          .select("e.t", "e.d.*")
          .where(F.col("t").isNotNull())
          .withColumn("ts", F.current_timestamp())
          .withColumn("pieces", F.length(
              F.regexp_replace(F.split(F.col("fen"), " ")[0], "[^a-zA-Z]", ""))))

metrics = (events
    .withWatermark("ts", "2 minutes")
    .groupBy(F.window("ts", "1 minute"))
    .agg(
        F.sum(F.when(F.col("t") == "fen", 1).otherwise(0)).alias("moves"),
        F.avg((F.col("wc") + F.col("bc")) / 2).alias("avg_clock"),
        F.min(F.least(F.col("wc"), F.col("bc"))).alias("min_clock"),
        F.avg(F.when(F.col("t") == "fen", F.col("pieces"))).alias("avg_pieces"),
        F.sum(F.when(F.col("t") == "featured", 1).otherwise(0)).alias("new_games"))
    .select(F.col("window.start").cast("string").alias("window_start"),
            "moves", "avg_clock", "min_clock", "avg_pieces", "new_games"))

def save(batch_df, batch_id):
    rows = batch_df.collect()
    if not rows:
        return
    con = sqlite3.connect(DB, timeout=30)
    con.executemany("INSERT OR REPLACE INTO metrics VALUES (?,?,?,?,?,?)",
                    [tuple(r) for r in rows])
    con.commit()
    con.close()
    print("batch", batch_id, "->", len(rows), "rows saved")

query = (metrics.writeStream.outputMode("update")
         .option("checkpointLocation", "/tmp/spark_checkpoints/metrics")
         .foreachBatch(save)
         .trigger(processingTime="5 seconds")
         .start())

SHOW_RAW = True

if SHOW_RAW:
    raw_query = (events.select("ts", "t", "lm", "wc", "bc", "pieces")
                 .writeStream.format("console")
                 .option("truncate", "false")
                 .option("checkpointLocation", "/tmp/spark_checkpoints/raw")
                 .outputMode("append")
                 .trigger(processingTime="5 seconds")
                 .start())

spark.streams.awaitAnyTermination()
