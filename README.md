<div align="center">

# PySpark 101

**Every command from the video, runnable: read and write any common format, clean and reshape data, see how Spark runs a job, and save it safely to Delta, on Databricks Free Edition and in a free Colab notebook.**

[Video](#) · [Interview questions](docs/interview-questions.md) · [Anti-patterns repo](https://github.com/firstprinciplesde/pyspark-anti-patterns)

</div>

```mermaid
flowchart LR
  G[data/make_data.py<br/>messy CSV, JSON, Parquet] --> V[(Unity Catalog volume)]
  V --> N[notebooks/ on Free Edition<br/>serverless, Spark 4.2]
  G --> L[local/ in Colab or on a laptop<br/>Spark UI at :4040]
  N --> D[(Delta tables)]
```

## Try it (5 minutes, no cluster)

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install pandas pyarrow
python data/make_data.py out        # about 12 MB of invented, messy data
head -4 out/orders.csv
```

```text
order_id,customer_id,order_date,amount,status,city,note
61736,66,2025-08-04,560.07,ship ped,Montreal,"said ""call first"""
74530,1066,15/02/2025,266.19,returned,Ottawa,
12730,1612,12/04/2025,275.94,Shipped,Vancouver,"gift, wrap it"
```

Three date formats, mixed-case status, a typo, quoted commas and line breaks inside notes, 1,000 duplicate rows. Everything else in the repo reads this file.

## What's inside

| Folder | What it is | Where it runs |
|---|---|---|
| `data/make_data.py` | Generates the dataset (seed 101, no real data) | anywhere with Python |
| `notebooks/00` to `20` | One Databricks source notebook per chapter group | Free Edition (serverless) |
| `local/` | Scripts that open the Spark UI: job counts per action, careless actions, executors, stages and tasks, Catalyst plans and rules, shuffle partitions, broadcast, skew | Colab (below) or your laptop (needs Java 17 or 21) |
| `colab/pyspark_internals.ipynb` | One notebook that sets up Java and PySpark and runs every script in `local/`, plus the tests | [Open in Colab](https://colab.research.google.com/github/firstprinciplesde/pyspark-101/blob/main/colab/pyspark_internals.ipynb) |
| `tests/` | pytest tests for the cleaning functions (`assertDataFrameEqual`) | Colab or your laptop |
| `docs/interview-questions.md` | The 50 most asked questions with short answers and the coding questions | read |

## Set up your copy

1. **Databricks:** sign up for [Free Edition](https://www.databricks.com/learn/free-edition). In Catalog, create schema `workspace.pyspark101` and a volume `raw` (the notebook `00_setup_data` does it).
2. Generate the data (above) and upload the six files in `out/` to the volume, or run the generator from a Git folder.
3. Import `notebooks/` as a Git folder (Workspace > Create > Git folder) and run them in order.
4. **Colab (no install):** [open the notebook](https://colab.research.google.com/github/firstprinciplesde/pyspark-101/blob/main/colab/pyspark_internals.ipynb) and choose Runtime, Run all.
5. **Laptop:** install Java 17 or 21, then `pip install pyspark pytest` and run `python local/11_actions.py` with `PYSPARK101_DATA=out`.

> [!NOTE]
> Free Edition is serverless only: no Spark UI, no `sparkContext`, no RDDs and no `df.cache()` (we tested: `NOT_SUPPORTED_WITH_SERVERLESS`). That is why the Spark UI chapters run in Colab or locally.

## What we measured

Numbers in the video come from these runs, not from docs. A few that surprised us (serverless, Spark 4.2.0, ANSI mode on):

| Check | Result |
|---|---|
| CSV with line breaks inside quotes, default read | 115,448 rows instead of 101,000 (no error) |
| `to_date` with a non-matching format | raises `CANNOT_PARSE_TIMESTAMP`; `try_to_date` returns NULL |
| `dropDuplicates(["id"])` to keep the latest row | kept the older row; a `row_number` window kept the newer |
| `df.cache()` | fails on serverless |
| 17 Delta commits | no checkpoint file yet (the "every 10 commits" claim does not hold here) |

Full list: [docs/findings.md](docs/findings.md).

## Costs and cleanup

Free Edition costs nothing. The notebooks create schema `workspace.pyspark101`, a volume `raw`, and a handful of tables in it. Drop the schema to clean up: `DROP SCHEMA workspace.pyspark101 CASCADE`.

## License

MIT, see [LICENSE](LICENSE).
