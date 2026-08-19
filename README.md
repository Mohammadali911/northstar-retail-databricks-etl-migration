# Northstar Retail: Legacy ETL Migration to Databricks

A portfolio simulation of a retail data-engineering migration from a fragile pandas/cron workflow to a Databricks PySpark and Delta Lake pipeline.

## Business problem

Northstar Retail receives a daily CSV export of customer orders. Its legacy ETL process is hard to audit, has no data-quality controls, and is not designed for reliable reporting.

## Objective

Deliver a trusted daily paid-sales table for Finance and Sales while preserving all source records for audit and investigation.

## Data grain

One record represents one customer order for one product.

## Architecture

```text
Legacy daily CSV export
        |
        v
Bronze Delta: raw orders + ingestion metadata
        |
        v
Silver Delta: standardized and validated orders
        |------------------------|
        v                        v
Gold Delta: daily sales     Quarantine: invalid records
by category                 + rejection reason# northstar-retail-databricks-etl-migration
