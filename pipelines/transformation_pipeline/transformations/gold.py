
from pyspark import pipelines as dp 
from pyspark.sql import functions as F

@dp.materialized_view(
    name="fintech.gold.fact_reconciled_transactions",
    cluster_by=["transaction_date","reconciliation_status"],
    comment="3-way transaction reconciliation across Orders, Payment Gateway, and Bank Settlements"
)
def fact_reconciled_transactions():
    orders_curr=(
        spark.read.table("fintech.silver.silver_orders")
            .filter(F.col("__END_AT").isNull())
            .select(
                F.col("order_id").alias("o_order_id"),
                "merchant_category",
                "order_status",
                "order_amount",
                "order_date"
            )
    )
    payment_curr=(
        spark.read.table("fintech.silver.silver_payments")
            .filter(F.col("__END_AT").isNull())
            .select(
                F.col("payment_id").alias("p_payment_id"),
                F.col("order_id").alias("p_order_id"),
                F.col("current_event_type").alias("payment_current_status"),
                "payment_method_type"
            )
    )
    payment_facts=(
        spark.read.table("fintech.silver.silver_payment_events_clean")
            .groupBy("payment_id")
            .agg(
                F.max(F.col("event_type")=="captured").alias("was_captured"),
                F.max(F.col("event_type")=="refunded").alias("was_refunded"),
                F.max(F.when(F.col("event_type")=="captured",F.col("amount"))).cast("decimal(12,2)").alias("captured_amount"),
                F.max(F.when(F.col("event_type") == "captured", F.col("expected_net_amount"))).cast("decimal(12,2)").alias("expected_net_amount"),
                F.max(F.when(F.col("event_type") == "captured", F.col("event_date"))).alias("capture_date"),
                F.max(F.when(F.col("event_type") == "refunded", F.col("event_date"))).alias("refund_date"),
            )
    )
    payments_combined=payment_curr.join(
        payment_facts,payment_curr.p_payment_id==payment_facts.payment_id,"left"
    ).drop(payment_facts.payment_id)

    settlements=(
        spark.read.table("fintech.silver.silver_settlements")
            .select(
                "settlement_id",
                F.col("payment_id").alias("s_payment_id"),
                F.col("order_id").alias("s_order_id"),
                F.col("bank_net_settled_amount"),
                F.col("settlement_date"),
                F.col("bank_utr")
            )
    )

    ref_date_df=settlements.agg(F.max("settlement_date").alias("reference_date"))

    joined=(
        orders_curr.join(payments_combined,orders_curr.o_order_id==payments_combined.p_order_id,"full_outer")
        .join(settlements,F.col("p_payment_id")==settlements.s_payment_id,"full_outer")
        .crossJoin(ref_date_df)
    )
    variance_expr=(F.col("expected_net_amount")-F.col("bank_net_settled_amount")).cast("decimal(12,2)")
    
    recon_status=(
        F.when(
            F.col("o_order_id").isNull() & F.col("p_payment_id").isNull() & F.col("settlement_id").isNotNull(),
            F.lit("ORPHAN_BANK_SETTLEMENT"),
        )
        .when(
            F.col("o_order_id").isNull() & F.col("p_payment_id").isNotNull(),
            F.lit("ORPHAN_GATEWAY_PAYMENT"),
        )
        .when(
            (F.col("order_status") == "PAID")
            & (
                F.col("p_payment_id").isNull()
                | ((F.col("payment_current_status") == "failed") & (~F.coalesce(F.col("was_captured"), F.lit(False))))
            ),
            F.lit("ORDER_PAID_NO_PAYMENT"),
        )
        .when(
            (F.col("order_status") == "FAILED")
            & (F.col("payment_current_status") == "failed")
            & F.col("settlement_id").isNull(),
            F.lit("FAILED_MATCHED"),
        )
        .when(
            ((F.col("order_status") == "REFUNDED") & (F.col("payment_current_status") != "refunded"))
            | ((F.col("order_status") != "REFUNDED") & (F.col("payment_current_status") == "refunded")),
            F.lit("REFUND_STATE_MISMATCH"),
        )
        .when(
            F.coalesce(F.col("was_captured"), F.lit(False))
            & F.col("settlement_id").isNotNull()
            & (F.abs(variance_expr) > F.lit(0.01)),
            F.lit("AMOUNT_MISMATCH"),
        )
        .when(
            F.coalesce(F.col("was_captured"), F.lit(False))
            & F.col("settlement_id").isNull()
            & (F.datediff(F.col("reference_date"), F.col("capture_date")) >= 2),
            F.lit("MISSING_SETTLEMENT_SLA_BREACH"),
        )
        .when(
            F.coalesce(F.col("was_captured"), F.lit(False)) & F.col("settlement_id").isNull(),
            F.lit("PENDING_SETTLEMENT"),
        )
        .when(
            (F.col("order_status") == "REFUNDED") & (F.col("payment_current_status") == "refunded"),
            F.lit("REFUNDED_RECONCILED"),
        )
        .when(
            (F.col("order_status") == "PAID")
            & (F.col("payment_current_status") == "captured")
            & F.col("settlement_id").isNotNull()
            & (F.abs(variance_expr) <= F.lit(0.01)),
            F.lit("MATCHED"),
        )
        .otherwise(F.lit("NEEDS_MANUAL_REVIEW"))
    )

    clean_statuses = ["MATCHED", "REFUNDED_RECONCILED", "PENDING_SETTLEMENT", "FAILED_MATCHED"]
    return joined.select(
        F.coalesce(F.col("o_order_id"), F.col("p_payment_id"), F.col("settlement_id")).alias("reconciliation_key"),
        F.col("o_order_id").alias("order_id"),
        F.col("p_payment_id").alias("payment_id"),
        F.col("settlement_id"),
        F.coalesce(F.col("order_date"), F.col("capture_date"), F.col("settlement_date")).alias("transaction_date"),
        F.col("merchant_category"),
        F.col("payment_method_type"),
        F.col("order_status"),
        F.col("payment_current_status"),
        F.coalesce(F.col("was_captured"), F.lit(False)).alias("was_captured"),
        F.coalesce(F.col("was_refunded"), F.lit(False)).alias("was_refunded"),
        F.col("order_amount"),
        F.col("captured_amount"),
        F.col("expected_net_amount"),
        F.col("bank_net_settled_amount"),
        variance_expr.alias("variance_amount_inr"),
        F.datediff(F.col("settlement_date"), F.col("capture_date")).alias("settlement_lag_days"),
        F.col("bank_utr"),
        recon_status.alias("reconciliation_status"),
        (~recon_status.isin(clean_statuses)).alias("is_discrepancy"),
        F.col("reference_date"),
    )


