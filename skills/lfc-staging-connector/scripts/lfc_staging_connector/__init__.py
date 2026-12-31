"""lfc_staging_connector: gateways' staging folders read as one table per table name with a tenant column in the
key (staging: plain Python), and that reader as a Lakeflow community connector (connector: needs pyspark and the
community framework, imported only where it runs). docs/design-lfc-n1.md, T6."""
from .staging import StagingError, StagingSet, pipeline_spec, roots_in  # noqa: F401
