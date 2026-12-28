# Databricks notebook source
# MAGIC %md
# MAGIC # 8. The radar
# MAGIC Pick a country that stops selling a product. See who is hit, and which sellers could help.

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

dbutils.widgets.text("seller", "CHN")
dbutils.widgets.text("product", "293359")
seller, product = dbutils.widgets.get("seller").strip().upper(), dbutils.widgets.get("product").strip()
started = time.time()
silver, names = table("silver", "trade"), table("silver", "countries")
# The data has no line for Taiwan. It is inside "Other Asia, nes", code S19.
seller = {"TWN": "S19"}.get(seller, seller)
args = {"seller": seller, "product": product}

found = spark.sql(f"SELECT max(name) FROM {names} WHERE iso3 = :seller", args={"seller": seller}).first()[0]
title = spark.sql(f"SELECT max(description) FROM {table('silver', 'products')} WHERE product = :product", args={"product": product}).first()[0]
if not found:
    dbutils.notebook.exit(f"No country with the code {seller!r}. Use 3 letters, for example CHN, IND or TWN.")
if not title:
    dbutils.notebook.exit(f"No product with the code {product!r}. Use a 6-digit HS 2017 code, for example 294110.")

hit = spark.sql(f"""
WITH y AS (SELECT max(year) AS year FROM {silver}),
t AS (SELECT s.* FROM {silver} s JOIN y USING (year) WHERE product = :product AND tons > 0),
shocked AS (SELECT country FROM {names} WHERE iso3 = :seller),
buyers AS (
  SELECT importer, sum(value_kusd) / 1000 AS bought_musd, sum(tons) AS tons,
         sum(CASE WHEN exporter IN (SELECT country FROM shocked) THEN tons ELSE 0 END) AS lost_tons
  FROM t GROUP BY importer
), helpers AS (
  SELECT t.importer, n.name, t.tons, row_number() OVER (PARTITION BY t.importer ORDER BY t.tons DESC) AS place
  FROM t JOIN {names} n ON n.country = t.exporter WHERE t.exporter NOT IN (SELECT country FROM shocked)
)
SELECT n.name AS buyer, round(b.bought_musd, 1) AS bought_million_usd, round(100 * b.lost_tons / b.tons, 1) AS depends_pct,
       round(b.lost_tons) AS lost_tons, coalesce(h.list, 'no other seller today') AS ask_first
FROM buyers b JOIN {names} n ON n.country = b.importer
LEFT JOIN (SELECT importer, concat_ws(', ', transform(array_sort(collect_list(struct(place, name))), x -> x.name)) AS list
           FROM helpers WHERE place <= 5 GROUP BY importer) h ON h.importer = b.importer
WHERE b.lost_tons > 0 AND b.bought_musd >= 1 ORDER BY b.lost_tons DESC LIMIT 12""", args=args)
display(hit)
power = spark.sql(f"""SELECT world_share s, growth_needed g, p.year y FROM {table('gold', 'supplier_power')} p JOIN {names} n ON n.country = p.exporter
  WHERE n.iso3 = :seller AND product = :product AND p.year = (SELECT max(year) FROM {silver})""", args=args).first()
if power is None:
    dbutils.notebook.exit(f"{found} did not sell {product} ({title}) in the newest year.")
rest = f"so all others together must sell {power.g:.0%} more to replace it" if power.g is not None else "and nobody else sells it"
lines = hit.toPandas().to_string(index=False) if hit.count() else "No country buys 1 million dollars or more of it and depends on this seller."
text = f"{found} stops selling {product} ({title}). Year {power.y}: it has {power.s:.0%} of the world market, {rest}.\n{lines}"
print(text)
dbutils.notebook.exit(text)
