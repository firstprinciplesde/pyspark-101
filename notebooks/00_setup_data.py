# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup: create the messy demo data in a Unity Catalog volume
# MAGIC Free Edition, serverless. Run once. Creates `workspace.pyspark101` with a volume `raw`, then writes the files that `data/make_data.py` generates locally.
# MAGIC If you cloned this repo to a Git folder, upload the files from `python data/make_data.py out` into the volume (Catalog > workspace > pyspark101 > raw > Upload), or run the generator cell below (same code, small enough for serverless).

# COMMAND ----------
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.pyspark101")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.pyspark101.raw")
print(spark.version)

# COMMAND ----------
# Generate the data straight into the volume (same seed and rules as data/make_data.py)
import runpy, sys, os
repo = os.path.dirname(os.path.dirname(dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()))
# Git folders are under /Workspace; make_data.py writes to a folder given as argument
gen = "/Workspace" + repo + "/data/make_data.py"
sys.argv = [gen, "/Volumes/workspace/pyspark101/raw"]
runpy.run_path(gen, run_name="__main__")

# COMMAND ----------
display(dbutils.fs.ls("/Volumes/workspace/pyspark101/raw"))
