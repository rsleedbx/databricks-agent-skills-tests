"""lfc_classic: a source database on a workspace's classic cluster (its driver), driven through the Command Execution
API, its files (changefeeds, exports) written straight into a UC Volume: cluster (find, make, run bash), engines (how
each database installs, starts and takes SQL there), catalog (the source catalog file a route reads, no UC connection), python -m lfc_classic (up, sql, workload, py,
sh, catalog, status, down).

Test and debug only, not a production deployment (why, and what production uses: lfc-source-classic's SKILL.md, "Test and debug only").
"""

# the one-line statement every entry point shows (python -m lfc_classic --help, status)
TEST_ONLY = ("Test and debug only: the database and Debezium Server share one classic driver (local disk, localhost, "
             "no HA or backups). Not a production deployment: see lfc-source-classic's SKILL.md, \"Test and debug only\".")
