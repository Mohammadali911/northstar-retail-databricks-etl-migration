# Migration Assessment: Northstar Retail Order ETL

## Current state

Northstar Retail’s daily customer-order CSV is processed by a monolithic pandas script scheduled with cron. The process has hardcoded logic, no durable raw-data layer, no quarantine path, and no automated reconciliation.

## Workload classification

- Processing type: daily batch
- Source: operational order-system CSV export
- Consumers: Finance, Sales, Operations, and data engineering
- Data grain: one order for one product

## Recommendation: Refactor

I chose a refactor rather than a lift-and-shift. Moving the pandas script unchanged would preserve its auditability and quality problems. A complete re-architecture would be unnecessary for this small batch workload.

The target Databricks design preserves the business logic while adding PySpark processing, Delta Lake tables, validation, quarantine handling, and repeatable tests.

## Target architecture

- **Bronze:** raw orders plus ingestion metadata
- **Silver:** standardized, validated order records and a quarantine table
- **Gold:** daily paid sales by category

## Production next steps

1. Replace sample records with cloud-storage ingestion using Auto Loader.
2. Schedule the notebook as a Databricks Job with failure alerts.
3. Move transformation logic into a Python package and add unit tests.
4. Use GitHub Actions or Databricks bundles for CI/CD.
5. Apply access controls and track data-quality metrics over time.
