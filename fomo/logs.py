"""Turn a transaction's log lines into (top-level programs, emitted event data).

Event data ("Program data: <base64>") is attributed to the program that is currently
executing, so a copycat program emitting look-alike events can't pollute our data.
"""
from __future__ import annotations

import re

_INVOKE = re.compile(r"^Program ([1-9A-HJ-NP-Za-km-z]{32,44}) invoke \[(\d+)\]$")
_EXIT = re.compile(r"^Program ([1-9A-HJ-NP-Za-km-z]{32,44}) (?:success|failed)")


def parse_logs(logs: list[str]) -> tuple[list[str], list[tuple[str | None, str]], bool]:
    stack: list[str] = []
    top: list[str] = []
    datas: list[tuple[str | None, str]] = []
    truncated = False
    for line in logs:
        if line.startswith("Program data: "):
            datas.append((stack[-1] if stack else None, line[14:]))
            continue
        m = _INVOKE.match(line)
        if m:
            pid, depth = m.group(1), int(m.group(2))
            del stack[depth - 1:]
            stack.append(pid)
            if depth == 1:
                top.append(pid)
            continue
        m = _EXIT.match(line)
        if m:
            if stack and stack[-1] == m.group(1):
                stack.pop()
            continue
        if line.startswith("Log truncated"):
            truncated = True
    return top, datas, truncated
