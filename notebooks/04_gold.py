# Databricks notebook source
# MAGIC %md
# MAGIC # 4. Gold: who depends on whom
# MAGIC Three tables that answer the real questions:
# MAGIC 1. `gold_supplier_power`: if this seller stops, how much more must everyone else sell?
# MAGIC 2. `gold_buyer_risk`: how much of a country's supply comes from one seller?
# MAGIC 3. `gold_price`: world price per ton by product and year.

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

batch_id, lines = new_batch_id(), []

started = time.time()
spark.sql(f"""
CREATE OR REPLACE TABLE {table('gold', 'supplier_power')} CLUSTER BY (year, product)
COMMENT 'One row per year, product and seller. growth_needed = how much all other sellers together must grow to replace this one (1.0 = they must double)'
AS WITH sold AS (
  SELECT year, product, exporter, sum(value_kusd) AS value_kusd, sum(tons) AS tons
  FROM {table('silver', 'trade')} GROUP BY ALL
), world AS (
  SELECT *, sum(value_kusd) OVER (PARTITION BY year, product) AS world_kusd,
         row_number() OVER (PARTITION BY year, product ORDER BY value_kusd DESC, exporter) AS seller_rank
  FROM sold
)
SELECT year, product, exporter, value_kusd, tons, world_kusd, seller_rank,
       value_kusd / world_kusd AS world_share,
       try_divide(value_kusd, world_kusd - value_kusd) AS growth_needed
FROM world""")
lines.append(log("gold", "supplier", batch_id, spark.table(table("gold", "supplier_power")).count(), started))

# COMMAND ----------

started = time.time()
spark.sql(f"""
CREATE OR REPLACE TABLE {table('gold', 'buyer_risk')} CLUSTER BY (year, importer)
COMMENT 'One row per year, buyer and product, with its biggest seller. concentration: 1.0 = one seller only'
AS WITH bought AS (
  SELECT year, importer, product, sum(value_kusd) AS bought_kusd, count(*) AS sellers,
         max_by(exporter, value_kusd) AS top_seller, max(value_kusd) AS top_kusd,
         sum(value_kusd * value_kusd) / pow(sum(value_kusd), 2) AS concentration
  FROM {table('silver', 'trade')} GROUP BY ALL
)
SELECT b.*, b.top_kusd / b.bought_kusd AS top_share, p.world_share AS seller_world_share, p.growth_needed
FROM bought b JOIN {table('gold', 'supplier_power')} p
  ON p.year = b.year AND p.product = b.product AND p.exporter = b.top_seller""")
lines.append(log("gold", "buyer", batch_id, spark.table(table("gold", "buyer_risk")).count(), started))

# COMMAND ----------

started = time.time()
spark.sql(f"""
CREATE OR REPLACE TABLE {table('gold', 'price')}
COMMENT 'World price per ton by product and year, using only trades where the weight is known'
AS SELECT year, product, sum(value_kusd) * 1000 / sum(tons) AS usd_per_ton, sum(tons) AS tons, sum(value_kusd) AS value_kusd
FROM {table('silver', 'trade')} WHERE tons > 0 GROUP BY ALL""")
lines.append(log("gold", "price", batch_id, spark.table(table("gold", "price")).count(), started))
dbutils.notebook.exit("\n".join(lines))
