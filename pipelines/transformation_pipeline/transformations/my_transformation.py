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









