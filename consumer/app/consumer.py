import os
import uuid
import psycopg2

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import from_json, col, to_timestamp, max as spark_max
from pyspark.sql.types import StructType, StructField, StringType

# ----------------------------
# Config
# ----------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "stock_ticks")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_DB = os.getenv("POSTGRES_DB", "stockdb")
POSTGRES_USER = os.getenv("POSTGRES_USER", "stock")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")
POSTGRES_TABLE = os.getenv("POSTGRES_TABLE", "stock_ohlc")

if not POSTGRES_PASSWORD:
    raise RuntimeError("Missing POSTGRES_PASSWORD (set it in .env)")

checkpoint_dir = os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/spark_checkpoints/stock_analysis")

jdbc_url = f"jdbc:postgresql://{POSTGRES_HOST}:5432/{POSTGRES_DB}"
postgres_jdbc_options = {
    "url": jdbc_url,
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver",
}

# Kafka JSON schema (matches producer payload)
kafka_data_schema = StructType([
    StructField("date", StringType(), True),
    StructField("open", StringType(), True),
    StructField("high", StringType(), True),
    StructField("low", StringType(), True),
    StructField("close", StringType(), True),
    StructField("volume", StringType(), True),
    StructField("symbol", StringType(), True),
])

# ----------------------------
# Spark
# ----------------------------
spark = SparkSession.builder.appName("KafkaSparkStreaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

raw_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

parsed_df = (
    raw_df.selectExpr("CAST(value AS STRING) AS value")
    .select(from_json(col("value"), kafka_data_schema).alias("data"))
    .select("data.*")
)

processed_df = parsed_df.select(
    to_timestamp(col("date"), "yyyy-MM-dd HH:mm:ss").alias("date"),
    col("open").cast("double").alias("open"),
    col("high").cast("double").alias("high"),
    col("low").cast("double").alias("low"),
    col("close").cast("double").alias("close"),
    col("volume").cast("long").alias("volume"),
    col("symbol").alias("symbol"),
)

# ✅ Batch-level dedupe (if Kafka delivers duplicates)
# If duplicates exist for the same (symbol, date), keep the "max" values.
# (You can change this rule later if you prefer last-write-wins with an ingest_ts.)
deduped_df = (
    processed_df.groupBy("symbol", "date")
    .agg(
        spark_max("open").alias("open"),
        spark_max("high").alias("high"),
        spark_max("low").alias("low"),
        spark_max("close").alias("close"),
        spark_max("volume").alias("volume"),
    )
)

def upsert_to_postgres(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.rdd.isEmpty():
        return

    stage_table = f"{POSTGRES_TABLE}_stage_{uuid.uuid4().hex}"

    # 1) Write batch to staging table
    (batch_df.write
        .format("jdbc")
        .mode("overwrite")
        .option("dbtable", stage_table)
        .options(**postgres_jdbc_options)
        .save()
    )

    # 2) Upsert stage -> final
    conn = psycopg2.connect(
        host=POSTGRES_HOST,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )
    conn.autocommit = True
    cur = conn.cursor()

    cur.execute(f"""
        INSERT INTO {POSTGRES_TABLE} (date, symbol, open, high, low, close, volume)
        SELECT date, symbol, open, high, low, close, volume
        FROM {stage_table}
        ON CONFLICT (symbol, date)
        DO UPDATE SET
            open = EXCLUDED.open,
            high = EXCLUDED.high,
            low = EXCLUDED.low,
            close = EXCLUDED.close,
            volume = EXCLUDED.volume;
    """)

    cur.execute(f"DROP TABLE IF EXISTS {stage_table};")
    cur.close()
    conn.close()

query = (
    deduped_df.writeStream
    .foreachBatch(upsert_to_postgres)
    .option("checkpointLocation", checkpoint_dir)
    .outputMode("update")  # ok because foreachBatch ignores output sink semantics
    .start()
)

query.awaitTermination()