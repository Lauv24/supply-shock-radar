# Databricks notebook source
# MAGIC %md
# MAGIC # 10. Data governance
# MAGIC Every table and column gets a written meaning, every table gets labels, and access follows one rule:
# MAGIC readers may read the gold tables only. The step fails if a table breaks these rules.

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

dbutils.widgets.text("readers", "")  # a group or user that may read the gold tables, empty = nobody
readers = dbutils.widgets.get("readers").strip()
started = time.time()
INFO = f"{CATALOG}.information_schema"
THIS = f"table_schema = '{SCHEMA}'"

# The meaning of a column is the same in every table, unless TABLES gives its own.
COLUMNS = {
    "year": "Calendar year of the trade",
    "product": "Product code, HS 2017, 6 digits. Text, because codes can start with 0",
    "exporter": "Country that sells, BACI number. Name is in silver_countries",
    "importer": "Country that buys, BACI number. Name is in silver_countries",
    "value_kusd": "Value in thousand US dollars",
    "tons": "Weight in metric tons. Empty when it is not known",
    "country": "BACI country number",
    "name": "Country name in English",
    "iso3": "Country code with 3 characters, for example IND",
    "description": "What the product code means",
    "release": "BACI release that this row comes from, for example 202601",
    "world_kusd": "World trade of this product in this year, thousand US dollars",
    "world_share": "Part of world trade by value that this seller has, 0 to 1",
    "seller_world_share": "Part of world trade by value that this seller has, 0 to 1",
    "seller_rank": "1 = biggest seller of this product in this year, by value",
    "growth_needed": "How much all other sellers together must grow to replace this seller. 1.0 = they must double",
    "bought_kusd": "Everything this country bought of this product, thousand US dollars",
    "sellers": "Number of countries it bought from",
    "top_seller": "Biggest seller, BACI country number",
    "top_kusd": "Bought from the biggest seller, thousand US dollars",
    "top_share": "Part bought from the biggest seller by value, 0 to 1",
    "concentration": "Sum of squared seller shares. 1.0 = one seller only",
    "usd_per_ton": "World price, US dollars per ton, from trades with a known weight",
    "t": "Raw year", "i": "Raw seller number", "j": "Raw buyer number", "k": "Raw product code",
    "v": "Raw value, thousand US dollars", "q": "Raw weight, metric tons",
    "code": "Raw product code", "country_code": "Raw country number", "country_name": "Raw country name",
    "country_iso2": "Raw country code, 2 letters", "country_iso3": "Raw country code, 3 letters",
    "_rescued_data": "Anything in the row that did not fit the known columns",
    "_file": "File that the row was read from", "_release": "BACI release of that file",
    "_batch_id": "Pipeline run that loaded the row", "_loaded_at": "Time when the row was loaded",
    "_problems": "Why the row was put aside",
    "step": "Pipeline step", "source": "Data source or table of that step", "batch_id": "Pipeline run or release",
    "rows": "Rows written or changed", "seconds": "Run time in seconds", "note": "Details of the run", "finished_at": "Time when the step ended",
    "top_before": "Tons sold by the top seller in the year before", "top_after": "Tons sold by the top seller in this year",
    "price_before": "Price of all other sellers in the year before, thousand US dollars per ton",
    "price_after": "Price of all other sellers in this year, thousand US dollars per ton",
    "top_change": "Change in tons sold by the top seller. -0.3 = 30% less", "log_move": "Natural log of price_after / price_before",
    "extra_price_rise": "Price rise above the middle rise of all products in that year",
    "pair_before": "Tons this buyer got from this seller in the year before", "pair_after": "Tons this buyer got from this seller in this year",
    "buyer_before": "Tons this buyer got from everyone in the year before", "buyer_after": "Tons this buyer got from everyone in this year",
    "seller_before": "Tons this seller sold to everyone in the year before", "seller_after": "Tons this seller sold to everyone in this year",
    "buyer_kusd": "Everything this buyer bought in the year before, thousand US dollars",
    "dependence": "Part of the buyer's tons that came from this seller in the year before, 0 to 1",
    "seller_change_elsewhere": "Change in tons this seller sold to all other buyers",
    "ran_short": "True when the buyer's total tons fell by 30% or more",
}
OWN = {
    ("gold_backtest", "shock"): "True when the top seller sold at least 30% fewer tons than the year before",
    ("gold_backtest", "world_kusd"): "World trade of this product in the year before, thousand US dollars",
    ("gold_backtest", "growth_needed"): "Score from the year before. 1.0 = all other sellers together must double",
    ("gold_shock_cases", "shock"): "True when the seller sold at least 30% fewer tons to all other buyers",
    ("gold_shock_cases", "seller_world_share"): "Part of world trade by value that this seller had in the year before, 0 to 1",
    ("gold_buyer_risk", "seller_world_share"): "Part of world trade by value that the biggest seller has, 0 to 1",
    ("gold_buyer_risk", "growth_needed"): "How much all others must grow to replace the biggest seller. 1.0 = they must double",
    ("gold_price", "tons"): "Tons in all trades with a known weight",
    ("gold_price", "value_kusd"): "Value of all trades with a known weight, thousand US dollars",
}
MISSING_TABLE_TEXT = {
    "bronze": "Raw rows, exactly as they came in the file. Never changed by hand",
    "quarantine": "Rows that could not be used, with the reason. Nothing is thrown away silently",
}

# COMMAND ----------

quote = lambda text: "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"
rows = spark.sql(f"SELECT table_name, column_name, ordinal_position p, comment FROM {INFO}.columns WHERE {THIS} ORDER BY 1, 3").collect()
described = {r.table_name: r.comment for r in spark.sql(f"SELECT table_name, comment FROM {INFO}.tables WHERE {THIS}").collect()}
unknown, changed = [], 0

for name in sorted(described):
    layer, base = name.split("_")[0], re.sub(r"_\d{4}_\d{4}$", "", name)
    todo = []
    for r in (r for r in rows if r.table_name == name):
        text = OWN.get((base, r.column_name)) or COLUMNS.get(r.column_name)
        if not text:
            unknown.append(f"{name}.{r.column_name}")
        elif text != r.comment:
            todo.append(f"`{r.column_name}` COMMENT {quote(text)}")
    if todo:
        spark.sql(f"ALTER TABLE {CATALOG}.{SCHEMA}.{name} ALTER COLUMN " + ", ".join(todo))
        changed += len(todo)
    if not described[name] and layer in MISSING_TABLE_TEXT:
        spark.sql(f"COMMENT ON TABLE {CATALOG}.{SCHEMA}.{name} IS {quote(MISSING_TABLE_TEXT[layer])}")
    tags = {"layer": layer if layer in ("bronze", "silver", "gold", "quarantine") else "log", "data_source": "own log" if name == "pipeline_log" else "CEPII BACI",
            "licence": "none" if name == "pipeline_log" else "Etalab 2.0", "personal_data": "no"}
    spark.sql(f"ALTER TABLE {CATALOG}.{SCHEMA}.{name} SET TAGS (" + ", ".join(f"{quote(k)} = {quote(v)}" for k, v in tags.items()) + ")")

if readers:
    who = f"`{readers}`"
    spark.sql(f"GRANT USE SCHEMA ON SCHEMA {CATALOG}.{SCHEMA} TO {who}")
    for name in (n for n in described if n.startswith("gold_")):
        spark.sql(f"GRANT SELECT ON TABLE {CATALOG}.{SCHEMA}.{name} TO {who}")

# COMMAND ----------

RULES = {
    "every table says what it holds": f"SELECT table_name FROM {INFO}.tables WHERE {THIS} AND coalesce(comment, '') = ''",
    "every column has a written meaning": f"SELECT concat(table_name, '.', column_name) FROM {INFO}.columns WHERE {THIS} AND coalesce(comment, '') = ''",
    "every table has its 4 labels": f"""SELECT t.table_name FROM {INFO}.tables t LEFT JOIN {INFO}.table_tags g
        ON g.schema_name = t.table_schema AND g.table_name = t.table_name AND g.tag_name IN ('layer', 'data_source', 'licence', 'personal_data')
        WHERE t.{THIS} GROUP BY t.table_name HAVING count(g.tag_name) < 4""",
    "others may only read, and only gold": f"""SELECT concat(p.grantee, ' ', p.privilege_type, ' ', p.table_name) FROM {INFO}.table_privileges p
        JOIN {INFO}.tables t ON t.table_schema = p.table_schema AND t.table_name = p.table_name
        WHERE p.{THIS} AND p.grantee <> t.table_owner AND p.inherited_from = 'NONE' AND NOT (p.privilege_type = 'SELECT' AND p.table_name LIKE 'gold%')""",
    "no wide rights on the whole schema": f"""SELECT concat(p.grantee, ' ', p.privilege_type) FROM {INFO}.schema_privileges p JOIN {INFO}.schemata s ON s.schema_name = p.schema_name
        WHERE p.schema_name = '{SCHEMA}' AND p.grantee <> s.schema_owner AND p.inherited_from = 'NONE' AND replace(p.privilege_type, '_', ' ') <> 'USE SCHEMA'""",
}
lines, failed = [], 0
for rule, sql in RULES.items():
    broken = [r[0] for r in spark.sql(sql).collect()]
    failed += bool(broken)
    lines.append(f"{'FAIL' if broken else 'PASS'}  {rule}" + (f": {', '.join(broken[:10])}" if broken else ""))
lines.append(f"{len(described)} tables, {len(rows)} columns, {changed} meanings written in this run")
if unknown:
    lines.append("no meaning in the list yet: " + ", ".join(unknown))
log("govern", "all", new_batch_id(), changed, started, f"{failed} failed")
print("\n".join(lines))
if failed:
    raise AssertionError("\n".join(lines))

# COMMAND ----------

# The data dictionary, made from the catalog itself, so it cannot be out of date.
final = spark.sql(f"""SELECT t.table_name, t.comment AS about, c.column_name, c.data_type, c.comment FROM {INFO}.tables t
  JOIN {INFO}.columns c ON c.table_schema = t.table_schema AND c.table_name = t.table_name WHERE t.{THIS} ORDER BY t.table_name, c.ordinal_position""").collect()
book, last = ["# Data dictionary", "", "Made by `10_governance` from Unity Catalog."], None
for r in final:
    if r.table_name != last:
        book += ["", f"## {r.table_name}", "", r.about, "", "| Column | Type | Meaning |", "|---|---|---|"]
        last = r.table_name
    book.append(f"| `{r.column_name}` | {r.data_type} | {r.comment} |")
dbutils.notebook.exit("\n".join(lines) + "\n=====\n" + "\n".join(book))
