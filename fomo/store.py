"""Crash-safe storage: plain JSONL per UTC hour, gzipped once the hour is over.

data/events/YYYY-MM-DD/HH.jsonl  (current hour, appended, flushed every second)
data/events/YYYY-MM-DD/HH.jsonl.gz  (finished hours)
"""
from __future__ import annotations

import gzip
import json
import logging
import shutil
import threading
import time
from pathlib import Path

log = logging.getLogger("store")


def _gzip_file(path: Path) -> None:
    target = path.with_name(path.name + ".gz")
    n = 1
    while target.exists():
        target = path.with_name(f"{path.stem}_{n}.jsonl.gz")
        n += 1
    tmp = target.with_name(target.name + ".tmp")
    try:
        with open(path, "rb") as src, gzip.open(tmp, "wb", compresslevel=6) as dst:
            shutil.copyfileobj(src, dst, 1 << 20)
        tmp.rename(target)
        path.unlink()
    except Exception:
        log.exception("gzip failed for %s", path)


class HourlyStore:
    def __init__(self, root: Path):
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)
        self.hour: int | None = None
        self.fh = None
        self.path: Path | None = None
        self.rows = 0
        self._dumps = json.JSONEncoder(separators=(",", ":"), ensure_ascii=False).encode
        self._compress_leftovers()

    def _path_for(self, hour: int) -> Path:
        t = time.gmtime(hour * 3600)
        return self.root / time.strftime("%Y-%m-%d", t) / time.strftime("%H.jsonl", t)

    def _compress_leftovers(self) -> None:
        current = self._path_for(int(time.time() // 3600))
        for p in sorted(self.root.glob("*/*.jsonl")):
            if p != current:
                threading.Thread(target=_gzip_file, args=(p,), daemon=False).start()

    def write(self, row: dict) -> None:
        h = int(time.time() // 3600)
        if h != self.hour:
            self._rotate(h)
        self.fh.write(self._dumps(row))
        self.fh.write("\n")
        self.rows += 1

    def _rotate(self, h: int) -> None:
        old = self.path
        if self.fh:
            self.fh.close()
        self.hour = h
        self.path = self._path_for(h)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.fh = open(self.path, "a", buffering=1 << 20, encoding="utf-8")
        if old and old != self.path and old.exists():
            threading.Thread(target=_gzip_file, args=(old,), daemon=False).start()

    def flush(self) -> None:
        if self.fh:
            self.fh.flush()

    def close(self) -> None:
        if self.fh:
            self.fh.close()
            self.fh = None


class JsonlAppender:
    """Small append-only side files (gaps, prices, pools, stats)."""

    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.fh = open(path, "a", buffering=1, encoding="utf-8")  # line-buffered

    def write(self, row: dict) -> None:
        self.fh.write(json.dumps(row, separators=(",", ":")) + "\n")

    def close(self) -> None:
        self.fh.close()
