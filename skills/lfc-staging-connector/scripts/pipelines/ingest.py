# ingest.py: a pipeline source file for the Lakeflow Pipelines Editor (the community framework's
# pipeline-spec/example_ingest.py, for the staging connector): one AUTO CDC flow a table name, every tenant's rows in
# it, the tenant column in the key. Set CONNECTION (a connection whose options are connector_spec.yaml's), TABLES,
# CATALOG and SCHEMA. The pipeline's environment needs the community framework's wheel and this skill's packages
# (lfc-staging-connector, lfc-change-source, lfc-medallion).
from databricks.labs.community_connector.pipeline import ingest  # noqa: E402

from lfc_staging_connector.connector import StagingDataSource  # noqa: E402
from lfc_staging_connector.staging import pipeline_spec  # noqa: E402

CONNECTION = "<connection name>"
TABLES = ["<table>", "<table>"]
CATALOG, SCHEMA = "<destination catalog>", "<destination schema>"

spark.conf.set("spark.databricks.unityCatalog.connectionDfOptionInjection.enabled", "true")  # noqa: F821
spark.dataSource.register(StagingDataSource)  # noqa: F821
ingest(spark, pipeline_spec(CONNECTION, TABLES, CATALOG, SCHEMA))  # noqa: F821
