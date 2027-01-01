# Databricks notebook source
# MAGIC %md
# MAGIC # 1. Build Bronze, Silver and Gold
# MAGIC
# MAGIC Creates the tables and runs the batch pipeline on the sample data in this repo.
# MAGIC Attach to **Serverless** and choose **Run all**. It is safe to run again.
# MAGIC
# MAGIC Set `reset_tables` to `yes` only if an earlier run left duplicate rows. That
# MAGIC **empties every Bronze and Silver batch table** in `airline_ops` and reloads
# MAGIC them from the sample files.

# COMMAND ----------

dbutils.widgets.dropdown("reset_tables", "no", ["no", "yes"])
reset_tables = dbutils.widgets.get("reset_tables") == "yes"

# COMMAND ----------

import os
import sys

repo_root = os.path.dirname(os.getcwd())
assert os.path.isdir(f"{repo_root}/pipeline"), (
    f"Could not find the repo at {repo_root}. Open this notebook from its Git folder."
)
sys.path.insert(0, f"{repo_root}/pipeline")
BATCH_ID = "batch_demo_001"
print("Repo:", repo_root)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create schemas and tables

# COMMAND ----------

DDL_FILES = [
    "001_create_schemas.sql",
    "005_create_audit_tables.sql",
    "010_bronze_tables.sql",
    "006_create_rejected_tables.sql",
    "020_silver_tables.sql",
    "030_gold_tables.sql",
]

for file_name in DDL_FILES:
    with open(f"{repo_root}/sql/ddl/{file_name}") as ddl_file:
        lines = [line for line in ddl_file if not line.strip().startswith("--")]
    for statement in "".join(lines).split(";"):
        if statement.strip():
            spark.sql(statement)
    print("Done:", file_name)

# COMMAND ----------

if reset_tables:
    for table in [
        "bronze.flight_operations_raw",
        "bronze.airports_raw",
        "bronze.aircraft_reference_raw",
        "bronze.weather_metar_raw",
        "silver.airports_clean",
        "silver.aircraft_reference_clean",
        "silver.weather_observations_clean",
        "silver.flight_operations_clean",
        "silver.flight_operations_quarantine",
        "silver.route_reference",
    ]:
        spark.sql(f"TRUNCATE TABLE airline_ops.{table}")
    print("Bronze and Silver tables emptied")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze

# COMMAND ----------

from databricks_bronze_ingestion import BronzeIngestionJob, build_default_dataset_specs

specs = build_default_dataset_specs(f"file:{repo_root}", variant="mixed")
for result in BronzeIngestionJob(spark).ingest_all(specs, batch_id=BATCH_ID):
    print(result["target_table"], "rows:", result["rows_written"], "rescued:", result["rows_rescued"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver

# COMMAND ----------

from databricks_silver_transformation import SilverTransformationJob

for result in SilverTransformationJob(spark).run_all():
    print(result["target_table"], "rows:", result["rows_written"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Silver for duplicates before building Gold

# COMMAND ----------

check = spark.sql("""
    SELECT COUNT(*) AS flights,
           COUNT(DISTINCT flight_date, reporting_airline, flight_number,
                          origin_airport, dest_airport) AS unique_flights
    FROM airline_ops.silver.flight_operations_clean
""").first()
print(check)
assert check.flights > 0, "Silver has no flights."
assert check.flights == check.unique_flights, (
    "Silver has duplicate flights from an earlier batch. "
    "Set reset_tables to 'yes' and run this notebook again."
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold

# COMMAND ----------

from databricks_gold_transformation import GoldTransformationJob

for result in GoldTransformationJob(spark).run_all():
    print(result["target_table"], "rows:", result["rows_written"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Final check
# MAGIC With only the sample data loaded, expect 720 flights, 25 cancelled and 377 delayed.

# COMMAND ----------

display(spark.sql("""
    SELECT SUM(total_flights) AS flights,
           SUM(cancelled_flights) AS cancelled,
           SUM(delayed_arrival_flights) AS delayed
    FROM airline_ops.gold.on_time_performance_daily
"""))
