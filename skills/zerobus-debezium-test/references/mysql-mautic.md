# MySQL and an application's schema

`--engine mysql` runs MySQL 8.4 (`--src-image`) with Debezium Server's MySQL connector. `--app mautic` installs Mautic, an open-source marketing application, into each source database (**mautic-source**). The test collects the installed schema back as the model, and **cdc-table-plan** guesses each table's silver, written to `<volume>/_plan.yaml`. The rounds are the application's own traffic (`--app-rounds`). Silver orders events by binlog file, position and row. The snapshot is read through the run's UC connection after the producers stream (`--snap remote_query`), the log replaying over it.

**Foreign key actions aren't in the binlog through MySQL 9.5.** InnoDB carries out `ON DELETE CASCADE` and `SET NULL` itself and doesn't log the child rows it changes, so a binlog reader never sees those changes. The MySQL manual, "Replication and CASCADE": "the cascading deletes are handled internally by the InnoDB storage engine, which means that none of the changes are logged." From 9.6 the server handles foreign keys and logs those rows, unless `innodb_native_foreign_keys=ON`. Waiting doesn't help: the changes never arrive. Tested on each engine (the shell route's `fk-cascade-check.sh`, since removed): delete a parent and change a referenced key, then read the change log right away and again after a wait:

| Engine | Change log | CASCADE child deletes | SET NULL child updates | ON UPDATE CASCADE |
|---|---|---|---|---|
| MySQL 8.4 | binlog | missing | missing | missing |
| MariaDB 11.4 | binlog | missing | missing | missing |
| MySQL 9.7 | binlog | logged | logged | logged |
| PostgreSQL 16 | logical decoding | logged | logged | logged |
| SQL Server 2022 | CDC, Change Tracking | logged | logged | logged |
| Oracle 23 | LogMiner | logged | logged | (no such action) |

So on MySQL 8.4 a contact deleted in Mautic leaves its segment memberships and event-log rows in silver. Mautic's schema has 125 CASCADE and 65 SET NULL foreign keys.

How silver handles it (`zerobus_debezium.vm` decides by the version, as `fk_mode`: MariaDB and MySQL before 9.6 apply them; 9.6 and later only with `innodb_native_foreign_keys=ON`; `--fk-actions apply|logged` overrides):
- **The rules:** the collector records each foreign key's `on_delete` in the canonical schema (`fk.edges`).
- **Derived at the parent's position** (lfc-log-silver's `fk.with_actions`): each child's change source is wrapped, so its changes also hold, for each parent delete at position s, the child rows whose key matched just before s, as a delete at s (CASCADE) or as an update with the foreign key NULL at s (SET NULL). Deriving needs the child's state at s: its snapshot (a checkpoint's, once there is one) and its changes. A chain follows from wrapping parents first.
- **MERGE only:** a wrapped child is never in a shared group or AUTO CDC, so it stays on MERGE.
- **The plan:** a table such a foreign key changes can't be `[append]`. `classify.py` makes it `[scd1]`, and `plan.py` warns about an edit that appends it.
