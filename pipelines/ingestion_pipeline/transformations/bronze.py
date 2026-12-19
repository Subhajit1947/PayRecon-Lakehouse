from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_BASE = "/Volumes/fintech/raw/landing"
SCHEMA_LOCATION_BASE="/Volumes/fintech/raw/landing/_schema"
@dp.table(
    name="bronze_orders",
    comment="Raw append-only app order JSON drops via Auto Loader",
)
def bronze_orders():
    return(
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format","json")
            .option("cloudFiles.inferColumnTypes","true")
            .option("cloudFiles.schemaLocation",SCHEMA_LOCATION_BASE+"/orders")
            .load(LANDING_BASE+"/orders")
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_bronze_ingested_at", F.current_timestamp())
    )

@dp.table(
    name="bronze_payments",
    comment="Raw append-only payment gateway nested JSON webhooks via Auto Loader",
)
def bronze_payments():
    return(
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format","json")
            .option("cloudFiles.inferColumnTypes","true")
            .option("cloudFiles.schemaLocation",SCHEMA_LOCATION_BASE+"/payments")
            .load(LANDING_BASE+"/payments")
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_bronze_ingested_at", F.current_timestamp())
    )

@dp.table(
    name="bronze_settlements",
    comment="Raw append-only bank T+0/T+1 settlement CSV files via Auto Loader",
)
def settlements_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation",SCHEMA_LOCATION_BASE+"/settlements")
        .load(f"{LANDING_BASE}/settlements")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_bronze_ingested_at", F.current_timestamp())
    )








