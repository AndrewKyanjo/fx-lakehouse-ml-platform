import logging
import os

import boto3
from botocore.exceptions import ClientError
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.processing.spark_session import build_spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def ensure_silver_bucket() -> None:
    s3 = boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT_URL", "http://minio:9000"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", "minioadmin_change_me"),
    )
    bucket = os.getenv("S3_SILVER_BUCKET", "forex-silver")
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        s3.create_bucket(Bucket=bucket)


def transform_bronze_to_silver(bronze_df: DataFrame) -> DataFrame:
    # 1. Standardize types & filter invalid rates
    cleaned = (
        bronze_df.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
        .withColumn("ingested_at", F.to_timestamp("ingested_at"))
        .withColumn("quote_date", F.to_date("event_timestamp"))
        .withColumn("rate", F.col("rate").cast("double"))
        .filter(F.col("pair").isNotNull() & (F.col("rate") > 0) & F.col("quote_date").isNotNull())
    )

    # 2. Deduplicate: keep latest ingested record per (pair, quote_date)
    dedup_win = Window.partitionBy("pair", "quote_date").orderBy(F.col("ingested_at").desc())
    deduped = (
        cleaned.withColumn("_rn", F.row_number().over(dedup_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # 3. Enrich: daily & log returns + anomaly flag
    order_win = Window.partitionBy("pair").orderBy("quote_date")
    enriched = (
        deduped.withColumn("prev_rate", F.lag("rate").over(order_win))
        .withColumn(
            "daily_return",
            F.when(F.col("prev_rate").isNotNull(), (F.col("rate") - F.col("prev_rate")) / F.col("prev_rate")),
        )
        .withColumn(
            "log_return",
            F.when(F.col("prev_rate").isNotNull(), F.log(F.col("rate") / F.col("prev_rate"))),
        )
        .withColumn("is_outlier", F.coalesce(F.abs(F.col("daily_return")) > 0.05, F.lit(False)))
        .withColumn("silver_processed_at", F.current_timestamp())
    )
    return enriched


def run() -> None:
    ensure_silver_bucket()
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    bronze_path = f"s3a://{os.getenv('S3_BRONZE_BUCKET', 'forex-bronze')}/raw_quotes/"
    silver_path = f"s3a://{os.getenv('S3_SILVER_BUCKET', 'forex-silver')}/forex_quotes_silver"

    bronze_df = spark.read.parquet(bronze_path)
    silver_df = transform_bronze_to_silver(bronze_df)

    if DeltaTable.isDeltaTable(spark, silver_path):
        target = DeltaTable.forPath(spark, silver_path)
        (
            target.alias("t")
            .merge(
                silver_df.alias("s"),
                "t.pair = s.pair AND t.quote_date = s.quote_date",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.info("Merged %d rows into Silver Delta table: %s", silver_df.count(), silver_path)
    else:
        (
            silver_df.write.format("delta")
            .mode("overwrite")
            .partitionBy("pair")
            .save(silver_path)
        )
        logger.info("Created Silver Delta table (%d rows): %s", silver_df.count(), silver_path)

    spark.stop()


if __name__ == "__main__":
    run()