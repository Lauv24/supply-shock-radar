# Databricks notebook source
# MAGIC %md
# MAGIC # 7. Who runs short, and who fills the gap?
# MAGIC The price test (notebook 6) showed that the first score cannot say which prices will jump. This notebook tests the two
# MAGIC things the radar really claims. Rules were written before running, and the newest year is kept for one final test.
# MAGIC
# MAGIC * **Shock:** a seller with at least 10% of the world market sells at least 30% fewer tons to *everyone except this buyer*.
# MAGIC   Leaving the buyer out matters: otherwise the buyer's own loss would be counted as the cause.
# MAGIC * **Runs short:** the buyer's total tons from all sellers fall by at least 30%.
# MAGIC * **Score:** the share of the buyer's tons that came from that seller the year before.
# MAGIC * **Fills the gap:** the other seller whose tons to this buyer grew the most.
# MAGIC * Used: products with world trade of at least 10 million dollars, buyers who bought at least 1 million dollars of the product.

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

dbutils.widgets.text("first_year", "2018")
dbutils.widgets.text("last_year", "2023")
first, last = int(dbutils.widgets.get("first_year")), int(dbutils.widgets.get("last_year"))
started, silver = time.time(), table("silver", "trade")
cases = table("gold", f"shock_cases_{first}_{last}")

spark.sql(f"""
CREATE OR REPLACE TABLE {cases}
COMMENT 'One row per year, product, buyer and big seller: how much the buyer depended on the seller, and what happened next'
AS WITH t AS (
  SELECT year, product, exporter, importer, tons, value_kusd FROM {silver} WHERE tons > 0 AND year BETWEEN {first - 1} AND {last}
), seller AS (SELECT year, product, exporter, sum(tons) AS tons, sum(value_kusd) AS value_kusd FROM t GROUP BY ALL
), world AS (SELECT year, product, sum(tons) AS tons, sum(value_kusd) AS value_kusd FROM t GROUP BY ALL
), buyer AS (SELECT year, product, importer, sum(tons) AS tons, sum(value_kusd) AS value_kusd FROM t GROUP BY ALL
), before AS (
  SELECT t.year + 1 AS year, t.product, t.exporter, t.importer, t.tons AS pair_before, b.tons AS buyer_before, s.tons AS seller_before,
         b.value_kusd AS buyer_kusd, s.value_kusd / w.value_kusd AS seller_world_share
  FROM t JOIN seller s USING (year, product, exporter) JOIN world w USING (year, product) JOIN buyer b USING (year, product, importer)
  WHERE t.year < {last} AND w.value_kusd >= 10000 AND b.value_kusd >= 1000 AND s.value_kusd / w.value_kusd >= 0.1 AND t.tons <= 0.5 * s.tons
), after AS (
  SELECT x.*, coalesce(p.tons, 0) AS pair_after, coalesce(s.tons, 0) AS seller_after, coalesce(b.tons, 0) AS buyer_after
  FROM before x
  LEFT JOIN t p ON p.year = x.year AND p.product = x.product AND p.exporter = x.exporter AND p.importer = x.importer
  LEFT JOIN seller s ON s.year = x.year AND s.product = x.product AND s.exporter = x.exporter
  LEFT JOIN buyer b ON b.year = x.year AND b.product = x.product AND b.importer = x.importer
)
SELECT *, pair_before / buyer_before AS dependence,
  (seller_after - pair_after) / (seller_before - pair_before) - 1 AS seller_change_elsewhere,
  (seller_after - pair_after) / (seller_before - pair_before) - 1 <= -0.3 AS shock,
  buyer_after / buyer_before - 1 <= -0.3 AS ran_short
FROM after""")

# COMMAND ----------

def auc(score, hit):
    rank, n1, n0 = score.rank(), hit.sum(), (~hit).sum()
    return (rank[hit].sum() - n1 * (n1 + 1) / 2) / (n1 * n0)


pdf = spark.table(cases).select("year", "dependence", "shock", "ran_short", "buyer_kusd").toPandas()
bands = spark.sql(f"""
SELECT CASE WHEN dependence < 0.25 THEN '1 under 25%' WHEN dependence < 0.5 THEN '2 25-50%' WHEN dependence < 0.75 THEN '3 50-75%' ELSE '4 75% or more' END AS bought_from_this_seller,
  count_if(shock) AS shock_cases, round(100 * avg(CASE WHEN shock THEN int(ran_short) END), 1) AS ran_short_after_shock_pct,
  round(100 * avg(CASE WHEN NOT shock THEN int(ran_short) END), 1) AS ran_short_normal_pct
FROM {cases} GROUP BY ALL ORDER BY 1""")
display(bands)
s, n = pdf[pdf.shock], pdf[~pdf.shock]
lines = [f"years {first}-{last}: {len(pdf):,} cases, {len(s):,} with a shock", bands.toPandas().to_string(index=False), "",
         f"AUC after a shock: dependence {auc(s.dependence, s.ran_short):.3f}, simple guess 'small buyers run short' {auc(-s.buyer_kusd, s.ran_short):.3f}",
         f"AUC with no shock: dependence {auc(n.dependence, n.ran_short):.3f}",
         "by year: " + ", ".join(f"{y}: {auc(g.dependence, g.ran_short):.3f}" for y, g in s.groupby("year"))]

# COMMAND ----------

# Who fills the gap? Three ways to name helpers, using only the year before.
helpers = spark.sql(f"""
WITH hit AS (
  SELECT year, product, exporter AS lost_seller, importer FROM {cases} WHERE shock AND dependence >= 0.25
), t AS (SELECT year, product, exporter, importer, tons FROM {silver} WHERE tons > 0 AND year BETWEEN {first - 1} AND {last}
), seller AS (SELECT year, product, exporter, sum(tons) AS world_tons FROM t GROUP BY ALL
), options AS (
  SELECT h.*, s.exporter, s.world_tons, coalesce(b.tons, 0) AS had
  FROM hit h JOIN seller s ON s.year = h.year - 1 AND s.product = h.product AND s.exporter NOT IN (h.lost_seller, h.importer)
  LEFT JOIN t b ON b.year = h.year - 1 AND b.product = h.product AND b.exporter = s.exporter AND b.importer = h.importer
), ranked AS (
  SELECT *, row_number() OVER (PARTITION BY year, product, lost_seller, importer ORDER BY world_tons DESC, exporter) AS r_world,
            row_number() OVER (PARTITION BY year, product, lost_seller, importer ORDER BY had DESC, world_tons DESC, exporter) AS r_known
  FROM options
), blended AS (
  SELECT *, row_number() OVER (PARTITION BY year, product, lost_seller, importer ORDER BY 1 / (10 + r_world) + 1 / (10 + r_known) DESC, r_known) AS r_blend FROM ranked
), gain AS (
  SELECT h.year, h.product, h.lost_seller, h.importer, a.exporter, a.tons - coalesce(b.tons, 0) AS more
  FROM hit h JOIN t a ON a.year = h.year AND a.product = h.product AND a.importer = h.importer AND a.exporter <> h.lost_seller
  LEFT JOIN t b ON b.year = h.year - 1 AND b.product = h.product AND b.importer = h.importer AND b.exporter = a.exporter
), filler AS (
  SELECT year, product, lost_seller, importer, max_by(exporter, more) AS exporter FROM gain WHERE more > 0 GROUP BY ALL
)
SELECT count(*) AS cases,
  round(100 * avg(int(coalesce(r_world <= 3, false))), 1) AS world_top3, round(100 * avg(int(coalesce(r_known <= 3, false))), 1) AS known_top3, round(100 * avg(int(coalesce(r_blend <= 3, false))), 1) AS blend_top3,
  round(100 * avg(int(coalesce(r_world <= 5, false))), 1) AS world_top5, round(100 * avg(int(coalesce(r_known <= 5, false))), 1) AS known_top5, round(100 * avg(int(coalesce(r_blend <= 5, false))), 1) AS blend_top5
FROM filler f LEFT JOIN blended USING (year, product, lost_seller, importer, exporter)""").toPandas()
lines += ["", "real gap filler was in the named list (%):", helpers.to_string(index=False)]
log("test", "short", new_batch_id(), len(pdf), started, lines[3])
dbutils.notebook.exit("\n".join(lines))
