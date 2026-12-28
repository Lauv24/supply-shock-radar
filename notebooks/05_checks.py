# Databricks notebook source
# MAGIC %md
# MAGIC # 5. Checks
# MAGIC The pipeline stops here if the numbers do not add up.

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

started, results = time.time(), []


def check(name, sql, passed):
    value = spark.sql(sql).first()[0]
    results.append((name, passed(value), value))


silver, bronze = table("silver", "trade"), table("bronze", "trade")
# For each year, silver must match the newest release that has that year.
newest = f"""SELECT b.* FROM {bronze} b JOIN (SELECT t, max(_release) AS r FROM {bronze} GROUP BY t) m ON b.t = m.t AND b._release = m.r"""
check("silver rows + rows put aside - raw rows (must be 0)",
      f"SELECT (SELECT count(*) FROM {silver}) + (SELECT count(*) FROM {table('quarantine', 'trade')} q JOIN (SELECT t, max(_release) r FROM {bronze} GROUP BY t) m ON q.year = m.t AND q._release = m.r) - (SELECT count(*) FROM ({newest}))",
      lambda v: v == 0)
check("largest money gap in any year, silver against raw, as a share",
      f"""SELECT max(abs(s.v - r.v) / r.v) FROM (SELECT year, sum(value_kusd) v FROM {silver} GROUP BY year) s
          FULL JOIN (SELECT int(t) year, sum(double(trim(v))) v FROM ({newest}) GROUP BY t) r ON s.year = r.year""",
      lambda v: v is not None and v < 1e-9)
check("same trade twice", f"SELECT count(*) FROM (SELECT 1 FROM {silver} GROUP BY year, product, exporter, importer HAVING count(*) > 1)", lambda v: v == 0)
check("countries trading with themselves", f"SELECT count(*) FROM {silver} WHERE exporter = importer", lambda v: v == 0)
check("country codes with no name", f"SELECT count(DISTINCT c) FROM (SELECT exporter c FROM {silver} UNION SELECT importer FROM {silver}) x LEFT ANTI JOIN {table('silver', 'countries')} n ON x.c = n.country", lambda v: v == 0)
check("product codes with no name", f"SELECT count(DISTINCT t.product) FROM {silver} t LEFT ANTI JOIN {table('silver', 'products')} p ON t.product = p.product", lambda v: v == 0)
check("largest gap from 100% when seller shares are added up",
      f"SELECT max(abs(s - 1)) FROM (SELECT sum(world_share) s FROM {table('gold', 'supplier_power')} GROUP BY year, product)", lambda v: v < 1e-6)

lines = [f"{'PASS' if ok else 'FAIL'}  {name}: {value}" for name, ok, value in results]
failed = [n for n, ok, _ in results if not ok]
log("checks", "all", new_batch_id(), len(results), started, f"{len(failed)} failed")
print("\n".join(lines))
if failed:
    raise AssertionError("\n".join(lines))
dbutils.notebook.exit("\n".join(lines))
