# Databricks notebook source
# Settings and small helpers shared by every notebook.

import time
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG, SCHEMA = "workspace", "trade"
VOLUME = f"/Volumes/{CATALOG}/{SCHEMA}/files"
LANDING = f"{VOLUME}/landing"          # one folder per source, new files arrive here
CHECKPOINTS = f"{VOLUME}/checkpoints"  # Auto Loader remembers finished files here
BASE_URL = "https://www.cepii.fr/DATA_DOWNLOAD/baci/data"  # CEPII BACI, licence Etalab 2.0

# One entry per source. A new source needs a new entry here, not new code.
# columns: target name -> (name in the file, type, required)
SOURCES = {
    "trade": {
        "key": ["year", "product", "exporter", "importer"],
        "columns": {
            "year": ("t", "int", True),
            "product": ("k", "string", True),
            "exporter": ("i", "int", True),
            "importer": ("j", "int", True),
            "value_kusd": ("v", "double", True),   # thousand US dollars
            "tons": ("q", "double", False),        # sometimes not known
        },
    },
    "countries": {
        "key": ["country"],
        "columns": {
            "country": ("country_code", "int", True),
            "name": ("country_name", "string", True),
            "iso3": ("country_iso3", "string", False),
        },
    },
    "products": {
        "key": ["product"],
        "columns": {"product": ("code", "string", True), "description": ("description", "string", True)},
    },
}


def table(layer, name):
    return f"{CATALOG}.{SCHEMA}.{layer}_{name}"


LOG = f"{CATALOG}.{SCHEMA}.pipeline_log"


def new_batch_id():
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")


def log(step, source, batch_id, rows, started, note=""):
    spark.sql(
        f"INSERT INTO {LOG} VALUES (:step, :source, :batch, :rows, :seconds, :note, current_timestamp())",
        args={"step": step, "source": source, "batch": batch_id, "rows": int(rows), "seconds": round(time.time() - started, 1), "note": note},
    )
    line = f"{step:7} {source:10} {int(rows):>12,} rows {time.time() - started:7.1f} s  {note}"
    print(line)
    return line
