"""ag: the Always On test's names and state, shared by ag-up.py, ag-sql.py and ag-down.py (lfc-source-podman).

    ag = Ag()                  # AG_NAME (default lfc-ag), AG_DIR (default $HOME/<AG_NAME>), PODMAN (default podman)
    ag.podman("ps")            # the container CLI (podman or docker), a CompletedProcess
    ag.env()                   # {"SA_PW": ..., "LFC_PW": ..., "CERT_PW": ...} from <AG_DIR>/ag.env, never printed

    ag.cert_sql("CERT_PW")     # the availability group's T-SQL, by the name of the sqlcmd variable with the password

Standard library only; ag-up.py makes ag.env, the others read it. The T-SQL here is also what zerobus_debezium.source
runs for its --ag source (a primary and a readable secondary for Debezium), so both make an availability group alike.
"""
from __future__ import annotations

import os
import re
import subprocess

from podman_host import Fail

NAME = re.compile(r"[A-Za-z0-9_-]+")


def valid_name(s: str) -> bool:
    """Letters, digits, _ and -: a name that's safe in a container, network, login or SQL identifier."""
    return NAME.fullmatch(s or "") is not None


class Ag:
    def __init__(self, env: dict | None = None):
        env = os.environ if env is None else env
        home = env.get("HOME") or os.path.expanduser("~")
        self.name = env.get("AG_NAME") or "lfc-ag"
        self.dir = env.get("AG_DIR") or os.path.join(home, self.name)
        self.pm = env.get("PODMAN") or "podman"
        self.home = home

    def podman(self, args: list[str], quiet: bool = False, check: bool = False, **kw) -> subprocess.CompletedProcess:
        """The container CLI's answer; check: a nonzero exit raises CalledProcessError. quiet: its stdout and stderr
        dropped (`>/dev/null 2>&1`)."""
        if quiet:
            kw.update(stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return subprocess.run([self.pm, *args], check=check, **kw)

    def env(self) -> dict:
        """ag.env's KEY=VALUE lines. Missing: the same failure a shell's `. ag.env` gives."""
        path = os.path.join(self.dir, "ag.env")
        try:
            with open(path) as f:
                lines = f.read().splitlines()
        except FileNotFoundError:
            raise Fail(f"{path}: No such file or directory", 1)
        out = {}
        for line in lines:
            k, eq, v = line.partition("=")
            if eq:
                out[k] = v
        return out


# --- the availability group's T-SQL (sqlcmd; pw: the scripting variable holding the certificate's password) ----------
CERTS = "/var/opt/mssql/certs"   # the folder both nodes mount: the primary writes the certificate, the secondary reads it


def cert_sql(pw: str) -> str:
    """The primary's database master key and the endpoints' certificate, backed up to CERTS for the secondary."""
    return f"""IF NOT EXISTS (SELECT 1 FROM sys.symmetric_keys WHERE name = '##MS_DatabaseMasterKey##')
  CREATE MASTER KEY ENCRYPTION BY PASSWORD = '$({pw})';
IF NOT EXISTS (SELECT 1 FROM sys.certificates WHERE name = 'ag_cert') BEGIN
  CREATE CERTIFICATE ag_cert WITH SUBJECT = 'lfc ag endpoint';
  BACKUP CERTIFICATE ag_cert TO FILE = '{CERTS}/ag_cert.cer'
    WITH PRIVATE KEY (FILE = '{CERTS}/ag_cert.pvk', ENCRYPTION BY PASSWORD = '$({pw})'); END
"""


def cert_secondary_sql(pw: str) -> str:
    """The secondary's master key and the primary's certificate, from CERTS."""
    return f"""IF NOT EXISTS (SELECT 1 FROM sys.symmetric_keys WHERE name = '##MS_DatabaseMasterKey##')
  CREATE MASTER KEY ENCRYPTION BY PASSWORD = '$({pw})';
IF NOT EXISTS (SELECT 1 FROM sys.certificates WHERE name = 'ag_cert')
  CREATE CERTIFICATE ag_cert FROM FILE = '{CERTS}/ag_cert.cer'
    WITH PRIVATE KEY (FILE = '{CERTS}/ag_cert.pvk', DECRYPTION BY PASSWORD = '$({pw})');
"""


ENDPOINT_SQL = """IF NOT EXISTS (SELECT 1 FROM sys.endpoints WHERE name = 'hadr_endpoint')
  CREATE ENDPOINT hadr_endpoint STATE = STARTED AS TCP (LISTENER_PORT = 5022)
    FOR DATABASE_MIRRORING (ROLE = ALL, AUTHENTICATION = CERTIFICATE ag_cert, ENCRYPTION = REQUIRED ALGORITHM AES);
"""


def ag_primary_sql(n: str, db: str, hp: str, hs: str) -> str:
    """The availability group on the primary: two replicas (hosts hp, hs), synchronous commit, automatic seeding, the
    secondary readable; db: its first database ("": none yet, each added later by add_database_sql)."""
    on = f"FOR DATABASE [{db}] " if db else "FOR "
    return f"""IF NOT EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = '{n}')
  CREATE AVAILABILITY GROUP [{n}] WITH (CLUSTER_TYPE = NONE) {on}REPLICA ON
    N'{hp}' WITH (ENDPOINT_URL = N'tcp://{hp}:5022', AVAILABILITY_MODE = SYNCHRONOUS_COMMIT, FAILOVER_MODE = MANUAL,
      SEEDING_MODE = AUTOMATIC, SECONDARY_ROLE (ALLOW_CONNECTIONS = ALL)),
    N'{hs}' WITH (ENDPOINT_URL = N'tcp://{hs}:5022', AVAILABILITY_MODE = SYNCHRONOUS_COMMIT, FAILOVER_MODE = MANUAL,
      SEEDING_MODE = AUTOMATIC, SECONDARY_ROLE (ALLOW_CONNECTIONS = ALL));
"""


def ag_secondary_sql(n: str) -> str:
    """The secondary joins the group and may create its databases (automatic seeding)."""
    return f"""IF NOT EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = '{n}') BEGIN
  ALTER AVAILABILITY GROUP [{n}] JOIN WITH (CLUSTER_TYPE = NONE);
  ALTER AVAILABILITY GROUP [{n}] GRANT CREATE ANY DATABASE; END
"""


def add_database_sql(n: str, db: str) -> str:
    """db into the group on the primary: full recovery and a full backup first (seeding needs the log chain)."""
    return f"""IF NOT EXISTS (SELECT 1 FROM sys.availability_databases_cluster WHERE database_name = N'{db}') BEGIN
  ALTER DATABASE [{db}] SET RECOVERY FULL;
  BACKUP DATABASE [{db}] TO DISK = N'/var/opt/mssql/data/{db}.bak' WITH INIT, FORMAT;
  ALTER AVAILABILITY GROUP [{n}] ADD DATABASE [{db}]; END
"""


# A SQL Server Agent job, made on every replica: every 10 minutes, on each user database in FULL recovery for which
# the node is the primary (or that is in no availability group), BACKUP LOG ... TO DISK = 'NUL'. An availability
# group needs FULL recovery, and without log backups the log grows until the disk is full (a secondary that can't
# grow its log goes SUSPECT). Lab only: NUL keeps no backup, so there is no restore chain. After a failover the new
# primary's job takes over. Made again (dropped first) when run twice.
LOG_BACKUP_JOB_SQL = """USE msdb;
SET NOCOUNT ON;
IF EXISTS (SELECT 1 FROM msdb.dbo.sysjobs WHERE name = N'lfc_log_backup_nul')
  EXEC msdb.dbo.sp_delete_job @job_name = N'lfc_log_backup_nul', @delete_unused_schedule = 1;
EXEC msdb.dbo.sp_add_job @job_name = N'lfc_log_backup_nul', @owner_login_name = N'sa',
  @description = N'Lab: log backup to NUL every 10 min on the primary of each FULL database (no restore chain).';
EXEC msdb.dbo.sp_add_jobstep @job_name = N'lfc_log_backup_nul', @step_name = N'backup log to NUL',
  @subsystem = N'TSQL', @database_name = N'master', @command = N'
SET NOCOUNT ON;
DECLARE @db sysname, @sql nvarchar(600), @failed int = 0;
DECLARE c CURSOR LOCAL FAST_FORWARD FOR
  SELECT name FROM sys.databases
  WHERE database_id > 4 AND state_desc = ''ONLINE'' AND recovery_model_desc = ''FULL''
    AND (replica_id IS NULL OR sys.fn_hadr_is_primary_replica(name) = 1);
OPEN c; FETCH NEXT FROM c INTO @db;
WHILE @@FETCH_STATUS = 0 BEGIN
  SET @sql = N''BACKUP LOG '' + QUOTENAME(@db) + N'' TO DISK = N''''NUL'''' WITH NO_COMPRESSION;'';
  BEGIN TRY EXEC (@sql); END TRY
  BEGIN CATCH
    -- 4214: never had a full backup (not in an AG); anything else is reported in the job history
    IF ERROR_NUMBER() <> 4214 BEGIN SET @failed += 1; PRINT @db + N'': '' + ERROR_MESSAGE(); END
  END CATCH
  FETCH NEXT FROM c INTO @db;
END
CLOSE c; DEALLOCATE c;
IF @failed > 0 RAISERROR(N''log backup failed on %d database(s)'', 16, 1, @failed);';
EXEC msdb.dbo.sp_add_jobschedule @job_name = N'lfc_log_backup_nul', @name = N'every 10 min',
  @freq_type = 4, @freq_interval = 1, @freq_subday_type = 4, @freq_subday_interval = 10, @active_start_time = 0;
EXEC msdb.dbo.sp_add_jobserver @job_name = N'lfc_log_backup_nul', @server_name = N'(local)';
SELECT name, enabled FROM msdb.dbo.sysjobs WHERE name = N'lfc_log_backup_nul';
"""


def state_sql(db: str) -> str:
    """On the secondary: its copy of db's synchronization state (SYNCHRONIZED once seeded and caught up)."""
    return ("SET NOCOUNT ON; SELECT synchronization_state_desc FROM sys.dm_hadr_database_replica_states "
            f"WHERE is_local = 1 AND database_id = DB_ID('{db}')\n")
