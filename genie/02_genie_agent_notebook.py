# Databricks notebook source
# MAGIC %md
# MAGIC # 2. Create and test the Genie Agent
# MAGIC
# MAGIC Run `01_run_pipeline_notebook` first. This notebook creates the agent, asks it
# MAGIC 10 questions, and compares its answers with SQL written by hand.

# COMMAND ----------

# MAGIC %pip install --upgrade --quiet databricks-sdk

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys
import time
from datetime import timedelta

from databricks.sdk import WorkspaceClient

sys.path.insert(0, os.path.dirname(os.getcwd()))
from genie.genie_config import (
    AGENT_DESCRIPTION,
    AGENT_TITLE,
    BENCHMARK,
    EXAMPLE_QUERIES,
    build_serialized_space,
    results_match,
)

w = WorkspaceClient()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check that every reference query runs

# COMMAND ----------

for item in EXAMPLE_QUERIES:
    spark.sql(item.sql).collect()

expected = {item.question: [tuple(row) for row in spark.sql(item.sql).collect()] for item in BENCHMARK}
for question, rows in expected.items():
    print(question, "->", rows)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the agent, or update it if it already exists

# COMMAND ----------

warehouses = list(w.warehouses.list())
assert warehouses, "No SQL warehouse found. Create one under SQL Warehouses first."
warehouse_id = warehouses[0].id


def find_agent(title):
    token = None
    while True:
        page = w.genie.list_spaces(page_token=token)
        for space in page.spaces or []:
            if space.title == title:
                return space.space_id
        token = page.next_page_token
        if not token:
            return None


settings = dict(
    title=AGENT_TITLE,
    description=AGENT_DESCRIPTION,
    warehouse_id=warehouse_id,
    serialized_space=build_serialized_space(),
)
space_id = find_agent(AGENT_TITLE)
if space_id:
    w.genie.update_space(space_id, **settings)
    print("Updated agent", space_id)
else:
    space_id = w.genie.create_space(**settings).space_id
    print("Created agent", space_id)

print("Open Genie in the left menu and choose:", AGENT_TITLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run the benchmark
# MAGIC
# MAGIC Takes a few minutes because it pauses between questions. `REVIEW` means the
# MAGIC result differed from mine: read the SQL before deciding whether it is wrong.

# COMMAND ----------

PAUSE_SECONDS = 13


def ask(question):
    """Return (sql, rows) for the last query Genie ran, or its text reply."""
    message = w.genie.start_conversation_and_wait(
        space_id, question, timeout=timedelta(minutes=5)
    )
    attachments = message.attachments or []
    queries = [a for a in attachments if a.query]
    if not queries:
        text = " ".join(a.text.content or "" for a in attachments if a.text)
        return f"No SQL. Reply: {text}", []
    attachment = queries[-1]
    result = w.genie.get_message_attachment_query_result(
        space_id, message.conversation_id, message.id or message.message_id, attachment.attachment_id
    )
    response = result.statement_response
    rows = (response.result.data_array if response and response.result else None) or []
    return attachment.query.query, rows


records = []
for number, item in enumerate(BENCHMARK, start=1):
    if number > 1:
        time.sleep(PAUSE_SECONDS)
    try:
        sql, rows = ask(item.question)
        status = "PASS" if results_match(expected[item.question], rows) else "REVIEW"
    except Exception as exc:
        sql, rows, status = str(exc), [], "ERROR"
    records.append((number, item.question, status, str(expected[item.question]), str(rows[:10]), sql))
    print(number, status, item.question)

passed = sum(record[2] == "PASS" for record in records)
print(f"\nScore: {passed}/{len(BENCHMARK)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save and show the results

# COMMAND ----------

results_df = spark.createDataFrame(
    records,
    "question_no INT, question STRING, status STRING, expected STRING, actual STRING, genie_sql STRING",
).selectExpr("current_timestamp() AS run_at", "*")
results_df.write.mode("append").saveAsTable("airline_ops.audit.genie_benchmark_results")

display(spark.sql("""
    SELECT * FROM airline_ops.audit.genie_benchmark_results
    WHERE run_at = (SELECT MAX(run_at) FROM airline_ops.audit.genie_benchmark_results)
    ORDER BY question_no
"""))
