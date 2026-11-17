# Banking Transaction Processing and Reconciliation Pipeline

A medallion-architecture (Bronze/Silver/Gold) pipeline that ingests daily banking transaction
extracts from SQL Server into Delta Lake, validates and deduplicates them, upserts changes
incrementally with Delta `MERGE`, builds reporting KPIs, and reconciles record counts and
financial totals between layers. It runs locally with PySpark and Delta Lake, and on Azure
Databricks with a config change, scheduled through Databricks Workflows.
