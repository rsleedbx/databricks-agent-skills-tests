# One DB-API connection per engine (references/python-drivers.md), with autocommit on: each INSERT commits by itself,
# so an interrupted fill loses at most the statements still running. The connect is lfc_source_contract.dbapi's (beside
# this file in the bundle, else from the checkout). The password comes from a file (the first line), never from the
# command line. A JDBC path (JPype) would be another function here returning the same kind of connection.
import os, sys

try:
    import dbapi                                   # the bundle: copied beside this file (bundle.py)
except ImportError:
    sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "lfc-source-contract", "scripts"))
    from lfc_source_contract import dbapi


def password(a):
    f = a.password_file or os.environ.get("LFC_PASSWORD_FILE")
    if not f: raise SystemExit("give --password-file (or LFC_PASSWORD_FILE): a file whose first line is the password")
    return open(os.path.expanduser(f)).readline().rstrip("\r\n")


def connect(engine, a, tries=10):
    """The engine's connection from fill.py's options (a), a server still starting tried again (tries in all)."""
    return dbapi.connect(engine, a.host, a.port, a.user, password(a), a.database, retry=tries - 1,
                         server=getattr(a, "server", None),
                         trust_server_certificate=bool(getattr(a, "trust_server_certificate", False)))
