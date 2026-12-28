# Databricks notebook source
# MAGIC %md
# MAGIC # 2. Bronze: keep the raw data
# MAGIC Auto Loader reads only the files it has not seen before and saves every row as it came,
# MAGIC plus which file and which release it came from. Nothing is fixed here.

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

lines = []
for source in SOURCES:
    started, batch_id = time.time(), new_batch_id()
    load_new_files(f"{LANDING}/{source}", f"{CHECKPOINTS}/{source}", table("bronze", source), batch_id)
    rows = spark.table(table("bronze", source)).where(F.col("_batch_id") == batch_id).count()
    lines.append(log("bronze", source, batch_id, rows, started))
dbutils.notebook.exit("\n".join(lines))
