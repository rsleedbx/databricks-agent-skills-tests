# Databricks notebook source
# silver: a customer-style silver layer over Lakeflow Connect destination tables. For each bronze table, an AUTO CDC
# SCD type 1 flow from the table's change data feed into silver_<table>, keyed on id and ordered by the commit
# version. A bronze table kept as SCD type 2 feeds only its current rows (__END_AT IS NULL), so silver stays one row
# per id. Used by postgres-empty-commits.sh to see which silver tables get commits when only some bronze tables change.
# Settings: bronze (catalog.schema), tables (comma list), scd2 (comma list: the bronze tables stored as SCD type 2).
# `spark` comes from the pipeline runtime.
# ruff: noqa: F821
import dlt
from pyspark.sql import functions as F

BRONZE = spark.conf.get("bronze")
TABLES = [t for t in spark.conf.get("tables").split(",") if t]
SCD2 = {t for t in spark.conf.get("scd2", "").split(",") if t}
META = ["_change_type", "_commit_version", "_commit_timestamp", "__START_AT", "__END_AT"]
CDF_COLS = {"_change_type", "_commit_version", "_commit_timestamp"}


def silver(t: str) -> None:
    @dlt.view(name=f"cdf_{t}")
    def cdf():
        df = (
            spark.readStream.option("readChangeFeed", "true")
            .table(f"{BRONZE}.{t}")
            .where("_change_type != 'update_preimage'")
        )
        if t in SCD2:   # the current version of each id: a new version is an insert with __END_AT null
            df = df.where("__END_AT IS NULL AND _change_type != 'delete'")
        return df

    dlt.create_streaming_table(f"silver_{t}")
    dlt.apply_changes(
        target=f"silver_{t}",
        source=f"cdf_{t}",
        keys=["id"],
        sequence_by=F.col("_commit_version"),
        apply_as_deletes=F.expr("_change_type = 'delete'"),
        except_column_list=[c for c in META if c in CDF_COLS or c in spark.read.table(f"{BRONZE}.{t}").columns],
        stored_as_scd_type=1,
    )


for _t in TABLES:
    silver(_t)
