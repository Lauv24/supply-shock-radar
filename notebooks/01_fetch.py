# Databricks notebook source
# MAGIC %md
# MAGIC # 1. Fetch
# MAGIC Downloads one release of the world trade data (CEPII BACI) and unpacks it, one CSV file per year.
# MAGIC Every January a new release adds a year and corrects older years.

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

import os
import shutil
import zipfile

import requests

dbutils.widgets.text("release", "202501")
release = dbutils.widgets.get("release")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA} COMMENT 'Supply Shock Radar: world trade data (CEPII BACI)'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.files")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {LOG}
  (step STRING, source STRING, batch_id STRING, rows BIGINT, seconds DOUBLE, note STRING, finished_at TIMESTAMP)
  COMMENT 'One row for each pipeline step that ran'""")

# COMMAND ----------

started = time.time()
os.makedirs(f"{VOLUME}/zips", exist_ok=True)
zip_path = f"{VOLUME}/zips/BACI_HS17_V{release}.zip"
url = f"{BASE_URL}/BACI_HS17_V{release}.zip"

expected = int(requests.head(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=30).headers["Content-Length"])
if not (os.path.exists(zip_path) and os.path.getsize(zip_path) == expected):
    with requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, stream=True, timeout=60) as r, open(zip_path, "wb") as f:
        r.raise_for_status()
        shutil.copyfileobj(r.raw, f, 8 << 20)
if os.path.getsize(zip_path) != expected:
    raise IOError("The download stopped early. Run this step again.")
download_seconds = time.time() - started

# COMMAND ----------

unpacked = []
with zipfile.ZipFile(zip_path) as z:
    for member in z.infolist():
        name = os.path.basename(member.filename)
        if name.startswith("BACI_"):
            source = "trade"
        elif name.startswith("country_codes"):
            source = "countries"
        elif name.startswith("product_codes"):
            source = "products"
        else:
            continue
        os.makedirs(f"{LANDING}/{source}", exist_ok=True)
        target = f"{LANDING}/{source}/{name}"
        if not (os.path.exists(target) and os.path.getsize(target) == member.file_size):
            with z.open(member) as src, open(target, "wb") as dst:
                shutil.copyfileobj(src, dst, 8 << 20)
        unpacked.append(f"{name} {member.file_size / 1e6:.0f} MB")

line = log("fetch", "all", release, len(unpacked), started, f"download {download_seconds:.0f} s")
dbutils.notebook.exit(line + "\n" + "\n".join(unpacked))
