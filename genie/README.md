# Genie Agent: ask the Gold tables in plain English

A Databricks Genie Agent over three Gold tables. Databricks provides the model.
This folder adds the business definitions, example queries and an accuracy test.

```
Question -> Genie Agent (instructions + examples) -> read-only SQL -> Gold tables -> answer
```

| File | Purpose |
|---|---|
| `01_run_pipeline_notebook.py` | Creates the tables and runs Bronze, Silver and Gold |
| `02_genie_agent_notebook.py` | Creates the agent and runs the 10-question benchmark |
| `genie_config.py` | Instructions, example queries, benchmark and comparison logic |

## Run it

1. In Databricks, create a Git folder from this repo and select the branch.
2. Open `genie/01_run_pipeline_notebook`, attach to Serverless, and choose **Run all**.
3. Open `genie/02_genie_agent_notebook` and choose **Run all**.
4. Open **Genie** and ask the *Airline Operations Assistant* a question.

If step 3 cannot create the agent through the API, create it in the Genie UI with the
three tables in `TABLES`, then paste in `INSTRUCTIONS` and `EXAMPLE_QUERIES`.

## Benchmark

The 10 test questions are separate from the examples taught to the agent. Each
answer is compared with the result of hand-written SQL, ignoring row order and
extra columns. Results are saved to `airline_ops.audit.genie_benchmark_results`.

**Score: 10/10**, run on Databricks Free Edition on 2 January 2027.

![Genie Agent answer](../docs/images/genie_agent_answer.png)

## Limits

- The data is synthetic: 720 flights, 2025-01-01 to 2025-03-01.
- Silver reruns are safe only within the same batch id. If the duplicate check in
  notebook 1 fails, rerun it with `reset_tables` set to `yes`.
- A small benchmark shows the setup works. It does not prove every answer is right.
