# Databricks notebook source
# MAGIC %md
# MAGIC # 6. Does the risk score really work?
# MAGIC The rules below were fixed before looking at any result.
# MAGIC
# MAGIC * **Shock:** the biggest seller of a product sells at least 30% fewer tons than the year before.
# MAGIC * **Outcome:** how much the price per ton of all the *other* sellers went up that year, compared with the middle product of that year (so general inflation is taken out).
# MAGIC * **Score:** `growth_needed`, taken from the year *before* the shock.
# MAGIC * **Question:** after a shock, do prices rise more when the score was high?
# MAGIC
# MAGIC Only products with world trade above 10 million dollars and known weights are used.

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

started = time.time()
power, silver = table("gold", "supplier_power"), table("silver", "trade")
spark.sql(f"""
CREATE OR REPLACE TABLE {table('gold', 'backtest')}
COMMENT 'One row per product and year: score the year before, what the top seller did, and what happened to the price of the others'
AS WITH sold AS (
  SELECT year, product, exporter, sum(tons) AS tons, sum(value_kusd) AS value_kusd
  FROM {silver} WHERE tons > 0 GROUP BY ALL
), top AS (
  SELECT year AS before_year, product, exporter AS top_seller, growth_needed, world_kusd
  FROM {power} WHERE seller_rank = 1 AND world_kusd >= 10000 AND growth_needed IS NOT NULL
), pairs AS (
  SELECT t.before_year + 1 AS year, t.product, t.top_seller, t.growth_needed, t.world_kusd,
    sum(CASE WHEN s.year = t.before_year AND s.exporter = t.top_seller THEN s.tons END) AS top_before,
    coalesce(sum(CASE WHEN s.year = t.before_year + 1 AND s.exporter = t.top_seller THEN s.tons END), 0) AS top_after,
    sum(CASE WHEN s.year = t.before_year AND s.exporter <> t.top_seller THEN s.value_kusd END)
      / sum(CASE WHEN s.year = t.before_year AND s.exporter <> t.top_seller THEN s.tons END) AS price_before,
    sum(CASE WHEN s.year = t.before_year + 1 AND s.exporter <> t.top_seller THEN s.value_kusd END)
      / sum(CASE WHEN s.year = t.before_year + 1 AND s.exporter <> t.top_seller THEN s.tons END) AS price_after
  FROM top t JOIN sold s ON s.product = t.product AND s.year IN (t.before_year, t.before_year + 1)
  WHERE t.before_year < (SELECT max(year) FROM {silver})
  GROUP BY ALL
), moved AS (
  SELECT *, top_after / top_before - 1 AS top_change, ln(price_after / price_before) AS log_move FROM pairs
  WHERE top_before > 0 AND price_before > 0 AND price_after > 0
)
SELECT *, exp(log_move - median(log_move) OVER (PARTITION BY year)) - 1 AS extra_price_rise, top_change <= -0.3 AS shock FROM moved""")

# COMMAND ----------

summary = spark.sql(f"""
WITH b AS (
  SELECT *, CASE WHEN growth_needed >= 1 THEN '3 high (others must double or more)' WHEN growth_needed >= 0.33 THEN '2 middle' ELSE '1 low (others must grow under a third)' END AS risk
  FROM {table('gold', 'backtest')}
)
SELECT shock, risk, count(*) AS cases, round(100 * median(extra_price_rise), 1) AS middle_extra_rise_pct,
       round(100 * avg(CASE WHEN extra_price_rise >= 0.2 THEN 1 ELSE 0 END), 1) AS jumped_20pct_or_more
FROM b GROUP BY ALL ORDER BY shock DESC, risk""")
display(summary)

pdf = spark.table(table("gold", "backtest")).select("year", "shock", "growth_needed", "extra_price_rise").toPandas()
lines = [summary.toPandas().to_string(index=False), ""]
for name, part in [("after a shock", pdf[pdf.shock]), ("no shock", pdf[~pdf.shock])]:
    rho = part[["growth_needed", "extra_price_rise"]].corr(method="spearman").iloc[0, 1]
    jump = part.extra_price_rise >= 0.2
    rank = part.growth_needed.rank()
    n1, n0 = jump.sum(), (~jump).sum()
    auc = (rank[jump].sum() - n1 * (n1 + 1) / 2) / (n1 * n0)
    lines.append(f"{name}: {len(part)} cases, rank link {rho:.3f}, AUC for a 20% jump {auc:.3f} (0.5 = a coin toss)")
by_year = pdf[pdf.shock].groupby("year").apply(lambda g: g[["growth_needed", "extra_price_rise"]].corr(method="spearman").iloc[0, 1])
lines.append("rank link after a shock, by year: " + ", ".join(f"{y}: {v:.2f}" for y, v in by_year.items()))
log("test", "score", new_batch_id(), len(pdf), started, lines[2])
dbutils.notebook.exit("\n".join(lines))
