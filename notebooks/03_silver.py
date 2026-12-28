# Databricks notebook source
# MAGIC %md
# MAGIC # 3. Silver: clean data
# MAGIC Takes each release that silver has not seen yet, oldest first. Gives every column its right type,
# MAGIC puts broken rows aside with the reason, and syncs the rest into silver one year at a time:
# MAGIC changed trades are updated, new ones are added, and trades the new release dropped are removed.

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

def add_types(rows, columns):
    """Text -> numbers. A value that cannot be turned becomes NULL. Problems with required columns are listed."""
    typed = rows.select(
        *[F.expr(f"try_cast(nullif(trim(`{raw}`), '') AS {kind})").alias(name) for name, (raw, kind, _) in columns.items()],
        F.col("_release"), F.col("_file"),
    )
    checks = [F.when(F.col(name).isNull(), F.lit(f"{name} is missing or not valid")) for name, (_, _, needed) in columns.items() if needed]
    if "value_kusd" in columns:
        checks.append(F.when(F.col("value_kusd") <= 0, F.lit("value is not above zero")))
        checks.append(F.when(~F.col("product").rlike("^[0-9]{6}$"), F.lit("product code is not 6 digits")))
    return typed.withColumn("_problems", F.array_compact(F.array(*checks)))


def same(columns):
    return " AND ".join(f"old.{c} <=> new.{c}" for c in columns)


def sync(good, source, year=None):
    """Make silver equal to the new release. Only rows that really changed are written."""
    config, target = SOURCES[source], table("silver", source)
    key, values = config["key"], [c for c in config["columns"] if c not in config["key"]]
    part = f"old.year = {year} AND " if year else ""
    match = part + " AND ".join(f"old.{k} = new.{k}" for k in key)
    drop = f"WHEN NOT MATCHED BY SOURCE AND old.year = {year} THEN DELETE" if year else ""
    good.createOrReplaceTempView("new_rows")
    r = spark.sql(f"""
        MERGE INTO {target} AS old USING new_rows AS new ON {match}
        WHEN MATCHED AND NOT ({same(values)}) THEN UPDATE SET {', '.join(f'{c} = new.{c}' for c in values)}, release = new.release
        WHEN NOT MATCHED THEN INSERT ({', '.join(key + values)}, release) VALUES ({', '.join('new.' + c for c in key + values)}, new.release)
        {drop}""").first()
    return {"updated": r["num_updated_rows"], "added": r["num_inserted_rows"], "removed": r["num_deleted_rows"]}


for source, config in SOURCES.items():
    names = ", ".join(f"{c} {kind}{' NOT NULL' if needed else ''}" for c, (_, kind, needed) in config["columns"].items())
    cluster = "year, product" if source == "trade" else config["key"][0]
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table('silver', source)} ({names}, release STRING) CLUSTER BY ({cluster})")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table('quarantine', source)} ({names.replace(' NOT NULL', '')}, _release STRING, _file STRING, _problems ARRAY<STRING>)")

# COMMAND ----------

lines = []
for source, config in SOURCES.items():
    done = {r[0] for r in spark.table(LOG).where((F.col("step") == "silver") & (F.col("source") == source)).select("batch_id").collect()}
    bronze = spark.table(table("bronze", source))
    releases = sorted(r[0] for r in bronze.select("_release").distinct().collect() if r[0] not in done)
    for release in releases:
        started = time.time()
        typed = add_types(bronze.where(F.col("_release") == release), config["columns"])
        spark.sql(f"DELETE FROM {table('quarantine', source)} WHERE _release = '{release}'")  # safe to run again
        typed.where(F.size("_problems") > 0).write.mode("append").saveAsTable(table("quarantine", source))
        good = typed.where(F.size("_problems") == 0).drop("_problems", "_file").withColumnRenamed("_release", "release").dropDuplicates(config["key"])
        changes = {}
        if source == "trade":
            years = sorted(int(r[0]) for r in bronze.where(F.col("_release") == release).select("t").distinct().collect())
            for year in years:
                c = sync(good.where(F.col("year") == year), source, year)
                changes[year] = c
                print(release, year, c)
            total = {k: sum(c[k] for c in changes.values()) for k in ("updated", "added", "removed")}
        else:
            total = sync(good, source)
        lines.append(log("silver", source, release, sum(total.values()), started, str(total)))
        if changes:
            lines += [f"   {y}: {c}" for y, c in changes.items()]

# COMMAND ----------

notes = {
    "trade": "World trade by year, product, seller and buyer. One row per flow, newest release. Source: CEPII BACI",
    "countries": "Country codes and names used in BACI",
    "products": "Product codes (HS 2017, 6 digits) and what they mean",
}
for source, note in notes.items():
    spark.sql(f"COMMENT ON TABLE {table('silver', source)} IS '{note}'")
dbutils.notebook.exit("\n".join(lines) or "nothing new")
