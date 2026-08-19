# Databricks notebook source
# MAGIC %md
# MAGIC # Northstar Retail: Legacy ETL Migration to Databricks
# MAGIC
# MAGIC ## Business scenario
# MAGIC Northstar Retail is a fictional multi-channel retailer that receives a daily CSV export of customer orders. Its legacy pandas and cron-based ETL process is difficult to audit, validate, and scale.
# MAGIC
# MAGIC ## Objective
# MAGIC Migrate the legacy batch ETL to a reliable Databricks pipeline using PySpark and Delta Lake. Deliver a business-ready daily paid-sales table for Finance and Sales.
# MAGIC
# MAGIC ## Data grain
# MAGIC Each source row represents one customer order for one product.
# MAGIC
# MAGIC ## Pipeline design
# MAGIC - **Bronze:** preserve raw orders and ingestion metadata.
# MAGIC - **Silver:** standardize types, calculate sales amounts, validate records, and quarantine failures.
# MAGIC - **Gold:** publish daily paid sales by category.
# MAGIC
# MAGIC ## Validation results
# MAGIC The sample batch reconciled 8 Bronze rows, 8 valid Silver rows, 0 quarantined rows, and 5 Gold records totaling $2,285.00.

# COMMAND ----------

from pyspark.sql import functions as F

raw_orders = [
    (1001, "2026-08-01", "C001", "Laptop", "Electronics", 1200.00, 1, "paid"),
    (1002, "2026-08-01", "C002", "Mouse", "Electronics", 25.00, 2, "paid"),
    (1003, "2026-08-02", "C003", "Desk", "Furniture", 450.00, 1, "cancelled"),
    (1004, "2026-08-02", "C001", "Monitor", "Electronics", 300.00, 2, "paid"),
    (1005, "2026-08-03", "C004", "Chair", "Furniture", 180.00, 1, "paid"),
    (1006, "2026-08-03", "C005", "Keyboard", "Electronics", 75.00, 1, "paid"),
    (1007, "2026-08-04", "C002", "Headphones", "Electronics", 150.00, 1, "returned"),
    (1008, "2026-08-04", "C003", "Lamp", "Furniture", 60.00, 3, "paid"),
]

columns = [
    "order_id", "order_date", "customer_id", "product_name",
    "category", "unit_price", "quantity", "order_status"
]

raw_df = spark.createDataFrame(raw_orders, columns)
display(raw_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Legacy ETL baseline
# MAGIC
# MAGIC This cell represents Northstar Retail’s original daily batch process. It uses pandas, contains transformation logic in one place, filters records without an audit trail, and has no data-quality checks or durable layered storage.
# MAGIC
# MAGIC **Migration decision:** Refactor the workload to PySpark and Delta Lake rather than lift-and-shift the script unchanged.

# COMMAND ----------

# LEGACY ETL BASELINE — intentionally monolithic and pandas-based.
# In a real legacy environment this would read:
# pd.read_csv("/shared/landing/orders.csv")

import pandas as pd

legacy_orders = raw_df.toPandas()

# Hardcoded transformations, no validation, no modularity, no Delta writes
legacy_orders["order_date"] = pd.to_datetime(legacy_orders["order_date"])
legacy_orders = legacy_orders[legacy_orders["order_status"] == "paid"]
legacy_orders["sales_amount"] = (
    legacy_orders["unit_price"] * legacy_orders["quantity"]
)

legacy_daily_sales = (
    legacy_orders
    .groupby(["order_date", "category"], as_index=False)["sales_amount"]
    .sum()
    .sort_values(["order_date", "category"])
)

display(legacy_daily_sales)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Bronze: raw and auditable ingestion
# MAGIC
# MAGIC Bronze stores every source record exactly as received and adds ingestion metadata. This layer preserves cancelled and returned orders for traceability and reruns.

# COMMAND ----------

# Create a dedicated schema for this portfolio project.
spark.sql("CREATE SCHEMA IF NOT EXISTS portfolio_project1")

# BRONZE: retain raw records and add ingestion metadata.
bronze_df = (
    raw_df
    .withColumn("ingested_at", F.current_timestamp())
    .withColumn("source_system", F.lit("legacy_csv_export"))
)

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_project1.bronze_orders")
)

display(spark.table("portfolio_project1.bronze_orders"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Silver: trusted and validated orders
# MAGIC
# MAGIC Silver standardizes data types, calculates order sales amounts, and applies validation rules. Invalid records are retained in a quarantine table rather than silently dropped.

# COMMAND ----------

# SILVER: standardize types, calculate business fields, and quarantine bad records.
bronze_orders = spark.table("portfolio_project1.bronze_orders")

silver_candidate = (
    bronze_orders
    .withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd"))
    .withColumn("unit_price", F.col("unit_price").cast("double"))
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("sales_amount", F.round(F.col("unit_price") * F.col("quantity"), 2))
    .withColumn("processed_at", F.current_timestamp())
)

valid_condition = (
    F.col("order_id").isNotNull()
    & F.col("order_date").isNotNull()
    & F.col("customer_id").isNotNull()
    & F.col("category").isNotNull()
    & (F.col("unit_price") > 0)
    & (F.col("quantity") > 0)
    & F.col("order_status").isin("paid", "cancelled", "returned")
)

valid_orders = silver_candidate.filter(valid_condition)

quarantine_orders = (
    silver_candidate
    .filter(~valid_condition)
    .withColumn(
        "rejection_reason",
        F.lit("Failed required-field, positive-value, date, or status validation")
    )
)

(
    valid_orders.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_project1.silver_orders")
)

(
    quarantine_orders.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("portfolio_project1.quarantine_orders")
)

display(spark.table("portfolio_project1.silver_orders"))

# COMMAND ----------

display(
    spark.sql("""
        SELECT
          (SELECT COUNT(*) FROM portfolio_project1.bronze_orders) AS bronze_rows,
          (SELECT COUNT(*) FROM portfolio_project1.silver_orders) AS valid_silver_rows,
          (SELECT COUNT(*) FROM portfolio_project1.quarantine_orders) AS quarantined_rows
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Gold: business-ready reporting
# MAGIC
# MAGIC Gold delivers daily paid sales by product category. Finance and Sales can query this table without needing to understand raw data or transformation logic.

# COMMAND ----------

# GOLD: a business-ready table for Northstar Retail's daily sales reporting.
spark.sql("""
    CREATE OR REPLACE TABLE portfolio_project1.gold_daily_category_sales
    AS
    SELECT
        order_date,
        category,
        COUNT(*) AS paid_order_count,
        ROUND(SUM(sales_amount), 2) AS daily_sales_amount
    FROM portfolio_project1.silver_orders
    WHERE order_status = 'paid'
    GROUP BY order_date, category
""")

display(
    spark.table("portfolio_project1.gold_daily_category_sales")
    .orderBy("order_date", "category")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Pipeline validation
# MAGIC
# MAGIC Automated assertions reconcile row counts and verify the expected business total. The pipeline fails before reporting if a critical expectation is violated.

# COMMAND ----------

# MAGIC %md
# MAGIC ## AI-assisted code review
# MAGIC
# MAGIC I used Databricks Genie Code for a read-only review of the Silver-layer transformation. I manually reviewed its recommendations and implemented a duplicate `order_id` validation.
# MAGIC
# MAGIC Deterministic Spark assertions remain the final quality control:
# MAGIC - source-to-target row-count reconciliation
# MAGIC - quarantine-record count
# MAGIC - unique order-ID check
# MAGIC - Gold output row count
# MAGIC - expected paid-sales total

# COMMAND ----------

# PIPELINE TESTS: fail fast if an expected result changes.
from pyspark.sql import functions as F
bronze_count = spark.table("portfolio_project1.bronze_orders").count()
silver_count = spark.table("portfolio_project1.silver_orders").count()
quarantine_count = spark.table("portfolio_project1.quarantine_orders").count()

gold_df = spark.table("portfolio_project1.gold_daily_category_sales")
gold_row_count = gold_df.count()
gold_total_sales = gold_df.agg(F.sum("daily_sales_amount")).first()[0]

duplicate_order_ids = (
    spark.table("portfolio_project1.silver_orders")
    .groupBy("order_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

assert bronze_count == 8, f"Expected 8 Bronze rows; found {bronze_count}"
assert silver_count == 8, f"Expected 8 valid Silver rows; found {silver_count}"
assert quarantine_count == 0, f"Expected 0 quarantined rows; found {quarantine_count}"
assert duplicate_order_ids == 0, (
    f"Expected no duplicate order IDs; found {duplicate_order_ids}"
)
assert gold_row_count == 5, f"Expected 5 Gold rows; found {gold_row_count}"
assert abs(float(gold_total_sales) - 2285.00) < 0.01, (
    f"Expected total Gold sales of 2285.00; found {gold_total_sales}"
)

print("All pipeline checks passed.")
print(f"Bronze rows: {bronze_count}")
print(f"Silver rows: {silver_count}")
print(f"Quarantined rows: {quarantine_count}")
print(f"Duplicate order IDs: {duplicate_order_ids}")
print(f"Gold rows: {gold_row_count}")
print(f"Gold total sales: ${gold_total_sales:,.2f}")