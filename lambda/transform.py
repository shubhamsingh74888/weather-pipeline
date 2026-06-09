import json
import os
import io
from datetime import datetime, timezone
import boto3
import pandas as pd

# Try importing Powertools (available via layer), fallback for local dev
try:
    from aws_lambda_powertools import Logger, Tracer, Metrics
    from aws_lambda_powertools.metrics import MetricUnit
    from aws_lambda_powertools.utilities.typing import LambdaContext
    logger = Logger(service="data-pipeline")
    tracer = Tracer(service="data-pipeline")
    metrics = Metrics(namespace="DataPipeline", service="transform")
    USE_POWERTOOLS = True
except ImportError:
    import logging
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)
    USE_POWERTOOLS = False

s3_client = boto3.client("s3")
dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(os.environ["METRICS_TABLE"])
PROCESSED_BUCKET = os.environ["PROCESSED_BUCKET"]


def read_s3_object(bucket: str, key: str) -> pd.DataFrame:
    """Read JSON or CSV from S3 into a DataFrame."""
    response = s3_client.get_object(Bucket=bucket, Key=key)
    content = response["Body"].read()
    if key.endswith(".json"):
        return pd.read_json(io.BytesIO(content))
    elif key.endswith(".csv"):
        return pd.read_csv(io.BytesIO(content))
    else:
        raise ValueError(f"Unsupported file type: {key}")


def transform_weather(df: pd.DataFrame) -> pd.DataFrame:
    """Apply business logic transformations."""
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
    df["year"]  = df["timestamp"].dt.year.astype(str)
    df["month"] = df["timestamp"].dt.month.astype(str).str.zfill(2)
    df["day"]   = df["timestamp"].dt.day.astype(str).str.zfill(2)
    df["feels_like_c"] = (
        df["temperature_c"] - 0.33 * df["humidity_pct"] / 100 * 6.105
    ).round(2)
    df["is_cold"] = df["temperature_c"] < 10
    df["city"] = df["city"].str.strip().str.title()
    return df.dropna()


def write_parquet(df: pd.DataFrame, key_prefix: str):
    """Write partitioned Parquet to processed S3 bucket.

    Partition columns (year, month, day) are encoded in the S3 path
    using Hive-style partitioning. They must NOT be included inside the
    Parquet file itself — doing so causes Glue/Athena to see duplicate
    columns and fail with HIVE_INVALID_METADATA.
    """
    for (year, month, day), group in df.groupby(["year", "month", "day"]):
        # ✅ Drop partition cols from file — already in the S3 path
        group = group.drop(columns=["year", "month", "day"])

        buffer = io.BytesIO()
        group.to_parquet(buffer, engine="pyarrow", index=False, compression="snappy")
        buffer.seek(0)
        out_key = (
            f"data/{key_prefix}/year={year}/month={month}/day={day}/"
            f"part-{datetime.now(timezone.utc).strftime('%H%M%S')}.parquet"
        )
        s3_client.put_object(Bucket=PROCESSED_BUCKET, Key=out_key, Body=buffer.read())
        logger.info(f"Parquet written: {out_key} ({len(group)} rows)")


def update_dynamodb(df: pd.DataFrame, source: str):
    """Write latest metrics to DynamoDB for fast API lookups."""
    latest = df.sort_values("timestamp").iloc[-1]
    table.put_item(Item={
        "pk": f"SOURCE#{source.upper()}",
        "sk": f"LATEST#{latest['city']}",
        "temperature_c": str(round(float(latest["temperature_c"]), 2)),
        "humidity_pct": str(int(latest["humidity_pct"])),
        "updated_at": latest["timestamp"].isoformat(),
        "ttl": int(datetime.now(timezone.utc).timestamp()) + 86400,  # 24h TTL
    })


def handler(event: dict, context):
    for record in event["Records"]:
        bucket = record["s3"]["bucket"]["name"]
        key    = record["s3"]["object"]["key"]
        logger.info(f"Processing: s3://{bucket}/{key}")
        source = "weather" if "weather" in key else "stock"
        try:
            df = read_s3_object(bucket, key)
            df = transform_weather(df)
            write_parquet(df, key_prefix=source)
            update_dynamodb(df, source)
            logger.info(f"Done: {len(df)} rows from {source}")
        except Exception as e:
            logger.error(f"Failed on {key}: {e}")
            raise  # Re-raise so Lambda retries → DLQ catches it
    return {"statusCode": 200, "processed": len(event["Records"])}