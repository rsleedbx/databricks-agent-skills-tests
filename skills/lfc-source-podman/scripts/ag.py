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


def state_sql(db: str) -> str:
    """On the secondary: its copy of db's synchronization state (SYNCHRONIZED once seeded and caught up)."""
    return ("SET NOCOUNT ON; SELECT synchronization_state_desc FROM sys.dm_hadr_database_replica_states "
            f"WHERE is_local = 1 AND database_id = DB_ID('{db}')\n")
