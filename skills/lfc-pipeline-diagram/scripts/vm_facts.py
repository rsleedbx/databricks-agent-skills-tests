#!/usr/bin/env python3
"""vm_facts.py azure <resource-group> <vm-name> | aws <instance-id>  [options]: the source VM's facts as one JSON line
for pipeline-diagram.py --source-facts: VM type, vCPU, RAM, disks (size, type, IOPS, MB/s), and over SSH the JuiceFS
mounts (object storage) and one database container's limits and data size.
  --subscription S (azure) | --region R --aws-profile P (aws)
  --ssh <user@host> [--key <file>]   read the VM itself: JuiceFS mounts, container limits, data size (sudo podman)
  --container <name>                 the database container (needs --ssh)

Laptop tools only (az, aws, ssh, through laptop.py): no Databricks call.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "cli-setup", "scripts"))
from laptop import run

SSH_REMOTE = (
    "findmnt -n -t fuse.juicefs -o SOURCE,TARGET | sed 's/^/J /';"
    " c='{ctr}'; [ -n \"$c\" ] || exit 0;"
    " sudo podman inspect \"$c\" --format 'L {{.HostConfig.NanoCpus}} {{.HostConfig.CpuQuota}} {{.HostConfig.CpuPeriod}} {{.HostConfig.Memory}}';"
    " sudo podman inspect \"$c\" --format '{{range .Config.Env}}{{println .}}{{end}}' | grep -E '^MSSQL_MEMORY_LIMIT_MB=' | sed 's/^/E /';"
    " src=$(sudo podman inspect \"$c\" --format '{{range .Mounts}}{{.Destination}} {{.Source}}{{println}}{{end}}'"
    " | grep -E '^(/var/opt/mssql|/var/lib/postgresql/data|/var/lib/mysql|/opt/oracle/oradata) ' | head -1 | cut -d' ' -f2);"
    " [ -n \"$src\" ] && echo \"D $src $(sudo du -sm \"$src\" | cut -f1)\""
)


def die(msg: str, code: int = 1):
    print(msg, file=sys.stderr)
    raise SystemExit(code)


def _cmd(argv: list, timeout: float = 120):
    """The command's JSON answer, or a stop with its own error."""
    rc, out, err = run(argv, timeout=timeout)
    if rc != 0:
        die((err or out).strip() or f"{argv[0]} failed")
    try:
        return json.loads(out) if out.strip() else {}
    except ValueError:
        die(f"{argv[0]}: not JSON")


def _num(x):
    """tonumber? for a text value: an int when whole, a float otherwise; None when it isn't a number."""
    if x is None:
        return None
    try:
        v = float(x) if "." in str(x) else int(str(x))
    except ValueError:
        try:
            v = float(x)
        except ValueError:
            return None
    return int(v) if isinstance(v, float) and v.is_integer() else v


def _norm(v):
    """A float that is whole prints as an int, as jq prints it."""
    return int(v) if isinstance(v, float) and v.is_integer() else v


def _azure(rg: str, vm: str, sub: str) -> tuple[dict, str]:
    def az(*args):
        return _cmd(["az", *args] + (["--subscription", sub] if sub else []))

    vmj = az("vm", "show", "-g", rg, "-n", vm, "-o", "json")
    size = vmj["hardwareProfile"]["vmSize"]
    loc = vmj["location"]
    skus = az("vm", "list-skus", "-l", loc, "--size", size, "--resource-type", "virtualMachines", "-o", "json")
    match = [s for s in skus if s.get("name") == size]
    caps = {c["name"]: c["value"] for c in (match[0].get("capabilities") or [])} if match else {}
    os_disk = vmj["storageProfile"]["osDisk"]["name"]
    disks = []
    for name in [os_disk] + [d["name"] for d in vmj["storageProfile"].get("dataDisks") or []]:
        d = az("disk", "show", "-g", rg, "-n", name, "-o", "json")
        disks.append({"role": "os" if name == os_disk else "data", "gb": d.get("diskSizeGB"),
                      "type": (d.get("sku") or {}).get("name"), "iops": d.get("diskIOPSReadWrite"),
                      "mbps": d.get("diskMBpsReadWrite")})
    vm_facts = {"cloud": "azure", "type": size, "cpu": _num(caps.get("vCPUs")), "ram_gb": _num(caps.get("MemoryGB")),
                "disks": disks}
    return vm_facts, "Azure Blob"


def _aws(iid: str, region: str, awsp: str) -> tuple[dict, str]:
    def aws(*args):
        extra = (["--region", region] if region else []) + (["--profile", awsp] if awsp else [])
        return _cmd(["aws", *args, *extra, "--output", "json"])

    ij = aws("ec2", "describe-instances", "--instance-ids", iid)["Reservations"][0]["Instances"][0]
    itype = ij["InstanceType"]
    tj = aws("ec2", "describe-instance-types", "--instance-types", itype)["InstanceTypes"][0]
    root = ij.get("RootDeviceName")
    vols = [m["Ebs"]["VolumeId"] for m in ij.get("BlockDeviceMappings") or [] if m.get("Ebs")]
    disks = []
    if vols:
        for v in aws("ec2", "describe-volumes", "--volume-ids", *vols).get("Volumes") or []:
            att = (v.get("Attachments") or [{}])[0]
            disks.append({"role": "os" if att.get("Device") == root else "data", "gb": v.get("Size"),
                          "type": v.get("VolumeType"), "iops": v.get("Iops"), "mbps": v.get("Throughput")})
    mem = (tj.get("MemoryInfo") or {}).get("SizeInMiB") or 0
    vm_facts = {"cloud": "aws", "type": itype, "cpu": (tj.get("VCpuInfo") or {}).get("DefaultVCpus"),
                "ram_gb": mem // 1024, "disks": disks}
    return vm_facts, "Amazon S3"


def _ssh(target: str, key: str, ctr: str) -> str:
    so = ["-o", "ConnectTimeout=20", "-o", "BatchMode=yes"] + (["-i", key] if key else [])
    rc, out, err = run(["ssh", *so, target, SSH_REMOTE.replace("{ctr}", ctr)], timeout=300)
    if rc == 255:   # ssh itself couldn't connect or log in
        die((err or "ssh failed").strip())
    return out


def _juicefs(remote: str, backend: str) -> list:
    return [{"name": (p[1].removeprefix("JuiceFS:")),
             "mount": p[2] if len(p) > 2 else None, "backend": backend}
            for p in (ln.split(" ") for ln in remote.splitlines() if ln.startswith("J "))]


def _db(remote: str, ctr: str, jfs: list) -> dict:
    def first(prefix: str):
        for ln in remote.splitlines():
            if ln.startswith(prefix + " "):
                return ln.split(" ")
        return []

    lim, env, dat = first("L"), first("E"), first("D")
    nano, quota, period, mem = ((lim + ["", "", "", "", ""])[1:5])
    cpu = None
    if _num(nano) not in (None, 0):
        cpu = _norm(_num(nano) / 1e9)
    elif _num(quota) not in (None, 0) and _num(quota) > 0 and _num(period):
        cpu = _norm(_num(quota) / _num(period))
    ram = None
    if _num(mem) not in (None, 0):
        ram = _norm(math.floor(_num(mem) / 1073741824 * 10 + 0.5) / 10)
    engine = None
    if len(env) > 1 and "=" in env[1]:
        mb = _num(env[1].split("=")[1])
        if mb is not None:
            engine = _norm(math.floor(mb / 1024 * 10 + 0.5) / 10)
    src = dat[1] if len(dat) > 1 else ""
    data_mb = _num(dat[2]) if len(dat) > 2 and dat[2] else None
    data_on = "juicefs" if src and any(m["mount"] and src.startswith(m["mount"]) for m in jfs) else "disk"
    return {"container": ctr, "cpu": cpu, "ram_gb": ram, "engine_ram_gb": engine, "data_mb": data_mb,
            "data_on": data_on}


def facts(argv=None) -> str:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("cloud", choices=("azure", "aws"))
    ap.add_argument("target", nargs="+", help="azure: <resource-group> <vm-name>; aws: <instance-id>")
    ap.add_argument("--subscription", default="")
    ap.add_argument("--region", default="")
    ap.add_argument("--aws-profile", dest="aws_profile", default="")
    ap.add_argument("--ssh", default="")
    ap.add_argument("--key", default="")
    ap.add_argument("--container", default="")
    a = ap.parse_args(argv)
    if a.cloud == "azure":
        if len(a.target) != 2:
            die("usage: vm_facts.py azure <resource-group> <vm-name> [options]", 2)
        vm, backend = _azure(a.target[0], a.target[1], a.subscription)
    else:
        if len(a.target) != 1:
            die("usage: vm_facts.py aws <instance-id> [options]", 2)
        vm, backend = _aws(a.target[0], a.region, a.aws_profile)
    jfs, db = [], None
    if a.ssh:
        remote = _ssh(a.ssh, a.key, a.container)
        jfs = _juicefs(remote, backend)
        if a.container:
            db = _db(remote, a.container, jfs)
    return json.dumps({"vm": vm, "db": db, "juicefs": jfs}, separators=(",", ":"), ensure_ascii=False)


def main(argv=None) -> int:
    print(facts(argv))
    return 0


if __name__ == "__main__":
    sys.exit(main())
