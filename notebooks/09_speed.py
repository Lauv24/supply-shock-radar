# Databricks notebook source
# MAGIC %md
# MAGIC # 9. Which way is faster?
# MAGIC The same question asked two ways on the raw table and the clean table, three runs each. The middle time counts.

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

from statistics import median
from pyspark.sql.types import DoubleType

raw, clean = spark.table(table("bronze", "trade")), spark.table(table("silver", "trade"))


@F.udf(DoubleType())
def to_number(text):
    try:
        return float(text)
    except (TypeError, ValueError):
        return None


def seconds(make):
    times = []
    for i in range(3):
        t = time.time()
        make(i).write.format("noop").mode("overwrite").save()
        times.append(time.time() - t)
    return median(times)


year = lambda df, col: df.where(F.col(col) == 2023)
results = {
    "text to number, Python function": seconds(lambda i: year(raw, "t").withColumn("x", to_number("v") + F.lit(i)).groupBy("i").agg(F.sum("x"))),
    "text to number, built-in Spark": seconds(lambda i: year(raw, "t").withColumn("x", F.expr("try_cast(v AS double)") + F.lit(i)).groupBy("i").agg(F.sum("x"))),
    "find one product, raw table": seconds(lambda i: raw.where((F.col("t") == str(2021 + i)) & (F.col("k") == "294110")).groupBy("i").agg(F.sum(F.expr("try_cast(v AS double)")))),
    "find one product, clean clustered table": seconds(lambda i: clean.where((F.col("year") == 2021 + i) & (F.col("product") == "294110")).groupBy("exporter").agg(F.sum("value_kusd"))),
}
text = "\n".join(f"{k}: {v:.2f} s" for k, v in results.items())
print(text)
dbutils.notebook.exit(text)
