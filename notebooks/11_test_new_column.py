# Databricks notebook source
# MAGIC %md
# MAGIC # 11. Test: a file with a new column
# MAGIC Started by `test_new_column.py`. Loads a small file, then one with an extra column, with the same code as `02_bronze`.
# MAGIC Uses its own folder and table, and removes both at the end.

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

dbutils.widgets.text("part", "")
part = dbutils.widgets.get("part")
folder, target = f"{VOLUME}/test_new_column", f"{CATALOG}.{SCHEMA}.test_new_column"

if part == "first":
    spark.sql(f"DROP TABLE IF EXISTS {target}")
    dbutils.fs.rm(folder, True)
    dbutils.fs.put(f"{folder}/in/a_V202501.csv", "t,i,v\n2023,156,10\n2023,699,20\n", True)
if part == "new_column":
    dbutils.fs.put(f"{folder}/in/b_V202601.csv", "t,i,v,quality\n2024,156,30,good\n", True)
if part in ("first", "new_column", "again"):
    load_new_files(f"{folder}/in", f"{folder}/check", target, part)
    dbutils.notebook.exit(", ".join(spark.table(target).columns))

# COMMAND ----------

try:
    rows = {r["v"]: r["quality"] for r in spark.table(target).select("v", "quality").collect()}
    count = spark.table(target).count()
    assert count == 3 and rows == {"10": None, "20": None, "30": "good"}, f"{count} rows, wrong: {rows}"
finally:
    spark.sql(f"DROP TABLE IF EXISTS {target}")
    dbutils.fs.rm(folder, True)
dbutils.notebook.exit(f"PASS  new column added, old rows kept, nothing loaded twice: {rows}")
