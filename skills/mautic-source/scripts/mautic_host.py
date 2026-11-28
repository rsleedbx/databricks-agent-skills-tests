#!/usr/bin/env python3
"""mautic_host.py: what setup.py and traffic.py share on the host that runs the Mautic containers (the source VM, over
SSH): podman as an argv (no shell), a plain HTTP request that doesn't follow redirects (its status code back), a
multipart form, and the generated admin password. Standard library only: it runs on the VM as shipped."""
from __future__ import annotations

import base64
import os
import shlex
import subprocess
import urllib.error
import urllib.request
import uuid

# a browser's user agent: Mautic doesn't track requests it takes for a bot (a script's own agent is one)
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
ADMIN_USER = "admin"


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None   # a 302 is the answer, not a page to follow (curl without -L does the same)


_OPENER = urllib.request.build_opener(_NoRedirect)


def podman(env_name: str = "PODMAN") -> list:
    """The podman command from the environment (it may be 'sudo podman' or a prefix), as argv."""
    return shlex.split(os.environ[env_name])


def run_merged(argv: list, timeout: float = 1800) -> tuple:
    """(exit code, stdout and stderr together) of a command, no shell."""
    p = subprocess.run(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout, check=False)
    return p.returncode, p.stdout.decode("utf-8", "replace")


def http(method: str, url: str, headers: dict | None = None, data: bytes | None = None, timeout: float = 20) -> tuple:
    """(status code, body bytes); 0 and b"" when there's no answer."""
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    try:
        with _OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()
    except (urllib.error.URLError, OSError):
        return 0, b""


def basic(user_password: str) -> str:
    """An Authorization header value for user:password."""
    return "Basic " + base64.b64encode(user_password.encode()).decode()


def multipart(fields: list) -> tuple:
    """(body, content type) of a multipart/form-data request with text fields [(name, value)], as curl -F sends them."""
    boundary = uuid.uuid4().hex
    parts = [f'--{boundary}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n' for k, v in fields]
    body = "".join(parts) + f"--{boundary}--\r\n"
    return body.encode(), f"multipart/form-data; boundary={boundary}"


def admin_password() -> str:
    """A generated admin password with an upper case letter, a lower case one and a digit (Mautic's rule)."""
    return "Aa1-" + base64.b64encode(os.urandom(18)).decode().translate({ord(c): None for c in "/+="})
