# Databricks notebook source
# MAGIC %md
# MAGIC # 2. Bronze: keep the raw data
# MAGIC Auto Loader reads only the files it has not seen before and saves every row as it came,
# MAGIC plus which file and which release it came from. Nothing is fixed here.

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

def load_new_files(source, batch_id):
    place = f"{CHECKPOINTS}/{source}"
    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{place}/schema")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")  # a new column in a file is added, not lost
        .option("header", True)
        .load(f"{LANDING}/{source}")
    )
    tidy = raw.select(
        "*",
        F.col("_metadata.file_name").alias("_file"),
        F.regexp_extract("_metadata.file_name", r"_V(\d{6})", 1).alias("_release"),
        F.lit(batch_id).alias("_batch_id"),
        F.current_timestamp().alias("_loaded_at"),
    )
    (
        tidy.writeStream.option("checkpointLocation", f"{place}/checkpoint")
        .option("mergeSchema", True)
        .trigger(availableNow=True)
        .toTable(table("bronze", source))
        .awaitTermination()
    )


lines = []
for source in SOURCES:
    started, batch_id = time.time(), new_batch_id()
    for attempt in range(3):
        try:
            load_new_files(source, batch_id)
            break
        except Exception as error:
            # When a file has a new column, Auto Loader notes it and stops. Starting again picks it up.
            if "UNKNOWN_FIELD" not in str(error) and "UnknownField" not in str(error):
                raise
            print(f"{source}: new column found, starting again")
    else:
        raise RuntimeError(f"{source}: columns kept changing")
    rows = spark.table(table("bronze", source)).where(F.col("_batch_id") == batch_id).count()
    lines.append(log("bronze", source, batch_id, rows, started))
dbutils.notebook.exit("\n".join(lines))
