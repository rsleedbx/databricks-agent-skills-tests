"""connector: the staging reader (staging.py) as a Lakeflow community connector: the LakeflowConnect interface of
databrickslabs/lakeflow-community-connectors (framework 0.2.0), so the framework's ingestion pipeline makes one AUTO
CDC flow (apply_changes) per table name, with a delete flow beside it (cdc_with_deletes).

Needs pyspark and the framework (lakeflow-community-connectors) where it runs; import it there only:

    from lfc_staging_connector.connector import StagingDataSource
    spark.dataSource.register(StagingDataSource)

Connection options (the Unity Catalog connection's, connector_spec.yaml): staging_roots (comma-separated gateway
staging folders) or staging_schema (/Volumes/<catalog>/<schema>: every gateway staging volume in it); tenant_from,
database, tenants, tables, tenant_column, cursor_column. Table option: max_records_per_batch.
"""
from __future__ import annotations

import re

from databricks.labs.community_connector.interface import LakeflowConnect
from databricks.labs.community_connector.sparkpds import LakeflowSource
from pyspark.sql.types import (BinaryType, BooleanType, ByteType, DataType, DateType, DecimalType, DoubleType,
                               FloatType, IntegerType, LongType, ShortType, StringType, StructField, StructType,
                               TimestampNTZType, TimestampType)

from .staging import CURSOR, TENANT, StagingSet, roots_in

SPARK = {"INT": IntegerType(), "INTEGER": IntegerType(), "BIGINT": LongType(), "LONG": LongType(),
         "SMALLINT": ShortType(), "TINYINT": ByteType(), "DOUBLE": DoubleType(), "FLOAT": FloatType(),
         "BOOLEAN": BooleanType(), "DATE": DateType(), "TIMESTAMP": TimestampType(),
         "TIMESTAMP_NTZ": TimestampNTZType(), "BINARY": BinaryType(), "STRING": StringType()}


def spark_type(sql: str) -> DataType:
    """A SQL type (the staging schema file's, gateway_staging.sql_type) as a Spark type; one not mapped: string."""
    t = sql.strip().upper()
    m = re.fullmatch(r"DECIMAL\((\d+),(\d+)\)", t.replace(" ", ""))
    if m:
        return DecimalType(int(m.group(1)), int(m.group(2)))
    return SPARK.get(t, StringType())


def _list(v: str | None):
    return [x.strip() for x in v.split(",") if x.strip()] if v else None


def staging_set(options: dict) -> StagingSet:
    """The connection's options as a StagingSet."""
    roots = _list(options.get("staging_roots")) or []
    if options.get("staging_schema"):
        roots += roots_in(options["staging_schema"])
    return StagingSet(roots, tenant_from=options.get("tenant_from") or "schema", database=options.get("database"),
                      tenants=_list(options.get("tenants")), tables=_list(options.get("tables")),
                      tenant_column=options.get("tenant_column") or TENANT,
                      cursor_column=options.get("cursor_column") or CURSOR)


class StagingLakeflowConnect(LakeflowConnect):
    """Gateway staging, one table per table name with a tenant column in the key."""

    def __init__(self, options: dict[str, str]) -> None:
        super().__init__(options)
        self._set = None

    @property
    def staging(self) -> StagingSet:
        if self._set is None:      # built lazily: nothing read on the driver until a method needs it
            self._set = staging_set(self.options)
        return self._set

    def list_tables(self) -> list[str]:
        return self.staging.list_tables()

    def get_table_schema(self, table_name: str, table_options: dict[str, str]) -> StructType:
        keys = set(self.staging.keys(table_name))
        return StructType([StructField(n, spark_type(t), nullable=n not in keys)
                           for n, t in self.staging.columns(table_name)])

    def read_table_metadata(self, table_name: str, table_options: dict[str, str]) -> dict:
        return {"primary_keys": self.staging.keys(table_name), "cursor_field": self.staging.cursor_column,
                "ingestion_type": "cdc_with_deletes"}

    def _limit(self, table_options: dict) -> int | None:
        v = (table_options or {}).get("max_records_per_batch")
        return int(v) if v else None

    def read_table(self, table_name: str, start_offset: dict, table_options: dict[str, str]):
        rows, offset = self.staging.read(table_name, start_offset, limit=self._limit(table_options))
        return iter(rows), offset

    def read_table_deletes(self, table_name: str, start_offset: dict, table_options: dict[str, str]):
        rows, offset = self.staging.read(table_name, start_offset, deletes=True, limit=self._limit(table_options))
        return iter(rows), offset


class StagingDataSource(LakeflowSource):
    _lakeflow_connect_cls = StagingLakeflowConnect
