"""
etl_pipeline.py
---------------
ETL pipeline that:
1. Downloads NYC Taxi public dataset (CSV)
2. Cleans and transforms with PySpark
3. Writes partitioned Parquet to S3 (simulating Glue ETL)
4. Registers table in Glue Catalog for Athena querying

Run: python etl_pipeline.py --s3-bucket your-bucket --region ap-south-1
"""

import argparse
import logging
import os
import boto3
import requests
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# Public NYC Taxi dataset (Jan 2023, ~50MB — free tier safe)
DATA_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet"
LOCAL_PATH = "/tmp/nyc_taxi_2023_01.parquet"


def download_dataset():
    """Download NYC Taxi dataset if not already present."""
    if os.path.exists(LOCAL_PATH):
        logger.info("Dataset already downloaded, skipping.")
        return LOCAL_PATH

    logger.info(f"Downloading dataset from {DATA_URL}...")
    response = requests.get(DATA_URL, stream=True)
    with open(LOCAL_PATH, "wb") as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)
    logger.info(f"Downloaded to {LOCAL_PATH}")
    return LOCAL_PATH


def create_spark_session(app_name: str = "NYC-Taxi-Analytics") -> SparkSession:
    """Create Spark session with S3 support."""
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def clean_and_transform(spark: SparkSession, input_path: str):
    """
    Clean and enrich the NYC Taxi dataset.
    Mirrors a production Glue ETL job.
    """
    logger.info("Reading raw dataset...")
    df = spark.read.parquet(input_path)
    logger.info(f"Raw records: {df.count():,}")

    # 1. Drop nulls on critical columns
    df = df.dropna(subset=["tpep_pickup_datetime", "tpep_dropoff_datetime",
                             "trip_distance", "fare_amount", "PULocationID", "DOLocationID"])

    # 2. Filter out invalid rows
    df = df.filter(
        (F.col("trip_distance") > 0) &
        (F.col("fare_amount") > 0) &
        (F.col("fare_amount") < 500) &            # remove outliers
        (F.col("trip_distance") < 100) &
        (F.col("passenger_count") > 0) &
        (F.col("passenger_count") <= 6)
    )

    # 3. Enrich with derived columns
    df = df.withColumn("trip_duration_mins",
        (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60
    ).withColumn("speed_mph",
        F.when(F.col("trip_duration_mins") > 0,
               F.col("trip_distance") / (F.col("trip_duration_mins") / 60)
        ).otherwise(0.0)
    ).withColumn("fare_per_mile",
        F.when(F.col("trip_distance") > 0,
               F.col("fare_amount") / F.col("trip_distance")
        ).otherwise(0.0)
    ).withColumn("pickup_hour",       F.hour("tpep_pickup_datetime")
    ).withColumn("pickup_day_of_week",F.dayofweek("tpep_pickup_datetime")
    ).withColumn("pickup_date",       F.to_date("tpep_pickup_datetime")
    ).withColumn("is_weekend",
        F.when(F.dayofweek("tpep_pickup_datetime").isin([1, 7]), True).otherwise(False)
    ).withColumn("payment_type_label",
        F.when(F.col("payment_type") == 1, "Credit Card")
         .when(F.col("payment_type") == 2, "Cash")
         .when(F.col("payment_type") == 3, "No Charge")
         .when(F.col("payment_type") == 4, "Dispute")
         .otherwise("Unknown")
    )

    # 4. Filter valid speed (0–100 mph)
    df = df.filter((F.col("speed_mph") >= 0) & (F.col("speed_mph") <= 100))

    # 5. Select final columns
    df = df.select(
        "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "passenger_count", "trip_distance", "PULocationID", "DOLocationID",
        "fare_amount", "tip_amount", "total_amount", "payment_type",
        "payment_type_label", "trip_duration_mins", "speed_mph",
        "fare_per_mile", "pickup_hour", "pickup_day_of_week",
        "pickup_date", "is_weekend",
        F.year("tpep_pickup_datetime").alias("year"),
        F.month("tpep_pickup_datetime").alias("month"),
    )

    logger.info(f"Cleaned records: {df.count():,}")
    return df


def write_to_s3(df, s3_bucket: str, prefix: str = "nyc-taxi/processed"):
    """Write DataFrame as partitioned Parquet to S3."""
    output_path = f"s3a://{s3_bucket}/{prefix}"
    logger.info(f"Writing to {output_path} (partitioned by year/month)...")

    (df.repartition(4)
       .write
       .mode("overwrite")
       .partitionBy("year", "month")
       .parquet(output_path)
    )
    logger.info("Write complete!")


def write_locally(df, output_path: str = "/tmp/nyc_taxi_processed"):
    """Write locally for testing without S3."""
    logger.info(f"Writing locally to {output_path}...")
    (df.repartition(4)
       .write
       .mode("overwrite")
       .partitionBy("year", "month")
       .parquet(output_path)
    )
    logger.info("Local write complete!")


def register_glue_table(s3_bucket: str, region: str, prefix: str = "nyc-taxi/processed"):
    """Register the Parquet dataset as an Athena-queryable table in Glue Catalog."""
    client = boto3.client("glue", region_name=region)

    try:
        client.create_database(DatabaseInput={"Name": "nyc_taxi_analytics"})
        logger.info("Created Glue database: nyc_taxi_analytics")
    except client.exceptions.AlreadyExistsException:
        logger.info("Glue database already exists")

    table_input = {
        "Name": "taxi_trips",
        "StorageDescriptor": {
            "Location": f"s3://{s3_bucket}/{prefix}/",
            "InputFormat":  "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {
                "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
            },
            "Columns": [
                {"Name": "vendor_id",           "Type": "int"},
                {"Name": "passenger_count",      "Type": "double"},
                {"Name": "trip_distance",        "Type": "double"},
                {"Name": "fare_amount",          "Type": "double"},
                {"Name": "tip_amount",           "Type": "double"},
                {"Name": "total_amount",         "Type": "double"},
                {"Name": "payment_type_label",   "Type": "string"},
                {"Name": "trip_duration_mins",   "Type": "double"},
                {"Name": "speed_mph",            "Type": "double"},
                {"Name": "fare_per_mile",        "Type": "double"},
                {"Name": "pickup_hour",          "Type": "int"},
                {"Name": "is_weekend",           "Type": "boolean"},
            ]
        },
        "PartitionKeys": [
            {"Name": "year",  "Type": "int"},
            {"Name": "month", "Type": "int"},
        ],
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {"classification": "parquet", "has_encrypted_data": "false"},
    }

    try:
        client.create_table(DatabaseName="nyc_taxi_analytics", TableInput=table_input)
        logger.info("Registered table: nyc_taxi_analytics.taxi_trips")
    except client.exceptions.AlreadyExistsException:
        client.update_table(DatabaseName="nyc_taxi_analytics", TableInput=table_input)
        logger.info("Updated existing table: nyc_taxi_analytics.taxi_trips")


def print_summary(df):
    """Print quick summary stats."""
    print("\n" + "="*60)
    print("DATASET SUMMARY")
    print("="*60)
    df.select(
        F.count("*").alias("total_trips"),
        F.round(F.avg("trip_distance"), 2).alias("avg_distance_miles"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare_usd"),
        F.round(F.avg("trip_duration_mins"), 2).alias("avg_duration_mins"),
        F.round(F.avg("speed_mph"), 2).alias("avg_speed_mph"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue_usd"),
    ).show()
    print("="*60 + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="NYC Taxi ETL Pipeline")
    parser.add_argument("--s3-bucket", default=None,         help="S3 bucket (skip for local run)")
    parser.add_argument("--region",    default="ap-south-1", help="AWS region")
    parser.add_argument("--local-only",action="store_true",  help="Write locally, skip S3 and Glue")
    args = parser.parse_args()

    # Step 1: Download data
    local_file = download_dataset()

    # Step 2: Spark session
    spark = create_spark_session()

    # Step 3: Transform
    df = clean_and_transform(spark, local_file)

    # Step 4: Summary
    print_summary(df)

    # Step 5: Write
    if args.local_only or not args.s3_bucket:
        write_locally(df)
    else:
        write_to_s3(df, args.s3_bucket)
        register_glue_table(args.s3_bucket, args.region)

    spark.stop()
    logger.info("ETL pipeline complete!")
