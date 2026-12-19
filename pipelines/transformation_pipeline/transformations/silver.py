from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.temporary_view(name="orders_valid_stream")
@dp.expect_all_or_drop({
    "no_rescued_data": "_rescued_data IS NULL",
    "valid_order_pk": "order_id IS NOT NULL AND user_id IS NOT NULL",
    "positive_order_amount": "order_amount IS NOT NULL AND order_amount > 0",
    "valid_order_status": "order_status IN ('PAID', 'FAILED', 'REFUNDED')",
    "valid_currency": "currency = 'INR'",
})
def orders_valid_stream():
    df = spark.readStream.table("fintech.bronze.bronze_orders")
    return df.select(
        F.col("order_id").cast("string").alias("order_id"),
        F.col("user_id").cast("string").alias("user_id"),
        F.col("customer_email").cast("string").alias("customer_email"),
        F.col("customer_phone").cast("string").alias("customer_phone"),
        F.upper(F.trim(F.col("merchant_category"))).alias("merchant_category"),
        F.col("order_amount").cast("decimal(12,2)").alias("order_amount"),
        F.col("currency").cast("string").alias("currency"),
        F.upper(F.trim(F.col("order_status"))).alias("order_status"),
        F.to_timestamp("created_at").alias("created_at"),
        F.to_date(F.to_timestamp("created_at")).alias("order_date"),
        F.to_timestamp("updated_at").alias("updated_at"),
        F.col("_rescued_data"),
    )


dp.create_streaming_table(
    name="silver_orders",
    comment="Cleaned order history tracked via AUTO CDC SCD Type 2 (PAID -> REFUNDED)",
)

dp.create_auto_cdc_flow(
    target="silver_orders",
    source="orders_valid_stream",
    keys=["order_id"],
    sequence_by=F.col("updated_at"),
    except_column_list=["_rescued_data"],
    stored_as_scd_type="2"
)


def opt_col(df, col_name, dtype="string"):
    """Safely select schema-evolving columns that do not exist yet on Days 1-4."""
    return F.col(col_name).cast(dtype) if col_name in df.columns else F.lit(None).cast(dtype)


@dp.table(
    name="silver_payment_events_clean",
    comment="Deduplicated, flattened, immutable payment gateway event ledger",
)
@dp.expect_all_or_drop({
    "no_rescued_data": "_rescued_data IS NULL",
    "valid_payment_keys": "event_id IS NOT NULL AND payment_id IS NOT NULL AND order_id IS NOT NULL",
    "positive_payment_amount": "amount IS NOT NULL AND amount > 0",
    "non_negative_fees": "gateway_fee >= 0 AND gst_on_fee >= 0",
    "valid_event_type": "event_type IN ('authorized', 'captured', 'refunded', 'failed')",
})
def payment_events_clean():
    df = spark.readStream.table("fintech.bronze.bronze_payments")

    pm_fields = df.schema["payment_method"].dataType.fieldNames()
    upi_vpa_expr = (
        F.col("payment_method.upi_vpa").cast("string")
        if "upi_vpa" in pm_fields
        else F.lit(None).cast("string")
    )

    cleaned = df.select(
        F.col("event_id").cast("string").alias("event_id"),
        F.col("payment_id").cast("string").alias("payment_id"),
        F.col("order_id").cast("string").alias("order_id"),
        F.lower(F.trim(F.col("event_type"))).alias("event_type"),
        F.col("amount").cast("decimal(12,2)").alias("amount"),
        F.col("currency").cast("string").alias("currency"),
        F.col("gateway_fee").cast("decimal(12,2)").alias("gateway_fee"),
        F.col("gst_on_fee").cast("decimal(12,2)").alias("gst_on_fee"),
        (
            F.col("amount").cast("decimal(12,2)")
            - F.col("gateway_fee").cast("decimal(12,2)")
            - F.col("gst_on_fee").cast("decimal(12,2)")
        ).cast("decimal(12,2)").alias("expected_net_amount"),
        F.col("payment_method.type").cast("string").alias("payment_method_type"),
        F.col("payment_method.network").cast("string").alias("payment_network"),
        F.col("payment_method.last4").cast("string").alias("card_last4"),
        upi_vpa_expr.alias("upi_vpa"),
        opt_col(df, "risk_score", "int").alias("risk_score"),
        F.to_timestamp("event_time").alias("event_time"),
        F.to_date(F.to_timestamp("event_time")).alias("event_date"),
        F.to_timestamp("ingested_at").alias("ingested_at"),
        F.col("_rescued_data"),
    )

    # Deduplicates BOTH exact retries (same event_id) and retry dupes (new event_id, same payment_id + event_type)
    return cleaned.dropDuplicates(["payment_id", "event_type"])


@dp.temporary_view(name="payments_cdc_source")
def payments_cdc_source():
    return spark.readStream.table("silver_payment_events_clean").select(
        "payment_id",
        "order_id",
        F.col("event_type").alias("current_event_type"),
        "amount",
        "gateway_fee",
        "gst_on_fee",
        "payment_method_type",
        "payment_network",
        "upi_vpa",
        "risk_score",
        "event_time",
    )


dp.create_streaming_table(
    name="silver_payments",
    comment="Out-of-order-safe payment state history sequenced by business event_time",
)

dp.create_auto_cdc_flow(
    target="silver_payments",
    source="payments_cdc_source",
    keys=["payment_id"],
    sequence_by=F.col("event_time"),
    stored_as_scd_type="2",
)


@dp.table(
    name="silver_settlements",
    comment="Cleaned, deduplicated, DECIMAL-precision bank settlements",
)
@dp.expect_all_or_drop({
    "no_rescued_data": "_rescued_data IS NULL",
    "valid_settlement_keys": "settlement_id IS NOT NULL AND payment_id IS NOT NULL AND bank_utr IS NOT NULL",
    "positive_settled_amounts": "bank_gross_amount > 0 AND bank_net_settled_amount > 0",
    "non_negative_bank_fees": "bank_gateway_fee >= 0 AND bank_gst_on_fee >= 0",
})
def silver_settlements():
    df = spark.readStream.table("fintech.bronze.bronze_settlements")
    return (
        df.select(
            F.col("settlement_id").cast("string").alias("settlement_id"),
            F.col("payment_id").cast("string").alias("payment_id"),
            F.col("order_id").cast("string").alias("order_id"),
            F.col("gross_amount").cast("decimal(12,2)").alias("bank_gross_amount"),
            F.col("gateway_fee").cast("decimal(12,2)").alias("bank_gateway_fee"),
            F.col("gst_on_fee").cast("decimal(12,2)").alias("bank_gst_on_fee"),
            F.col("net_settled_amount").cast("decimal(12,2)").alias("bank_net_settled_amount"),
            F.col("currency").cast("string").alias("currency"),
            F.to_date(F.col("settlement_date"), "yyyy-MM-dd").alias("settlement_date"),
            F.col("bank_utr").cast("string").alias("bank_utr"),
            F.col("_rescued_data"),
        )
        .dropDuplicates(["settlement_id"])
    )


