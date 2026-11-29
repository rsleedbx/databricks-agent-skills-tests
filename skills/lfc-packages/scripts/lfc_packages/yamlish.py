"""The subset of YAML that layers.yaml is written in (nested mappings, block lists "- x", flow lists "[a, b]"), stdlib only:
lfc-packages and the layers check read it without pyyaml."""
from __future__ import annotations

import re


def _scalar(text: str):
    text = text.strip()
    if text.startswith("[") and text.endswith("]"):
        inner = text[1:-1].strip()
        return [] if not inner else [x.strip() for x in inner.split(",")]
    return text


def parse_yaml(text: str) -> dict:
    lines = []
    for raw in text.splitlines():
        s = re.sub(r"(^|\s)#.*$", "", raw).rstrip()
        if s.strip():
            lines.append((len(s) - len(s.lstrip(" ")), s.strip()))

    def block(i: int, indent: int):
        if lines[i][1].startswith("- "):
            out = []
            while i < len(lines) and lines[i][0] == indent and lines[i][1].startswith("- "):
                out.append(_scalar(lines[i][1][2:]))
                i += 1
            return out, i
        out = {}
        while i < len(lines) and lines[i][0] == indent:
            key, _, rest = lines[i][1].partition(":")
            rest = rest.strip()
            i += 1
            if rest:
                out[key.strip()] = _scalar(rest)
            elif i < len(lines) and lines[i][0] > indent:
                out[key.strip()], i = block(i, lines[i][0])
            else:
                out[key.strip()] = {}
        return out, i

    if not lines:
        return {}
    value, _ = block(0, lines[0][0])
    return value
