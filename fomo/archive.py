"""Free history from Old Faithful (the public Solana ledger archive, files.old-faithful.net).

Each Solana epoch (~1 day) is one ~300-460 GB CAR file of every block and transaction. We stream it over
HTTP (nothing big touches the disk), keep only transactions that touch pump.fun / PumpSwap / the fomo
relayer / the pump.fun-app program, and run them through the SAME decoder as the live recorder.

    .venv/bin/python -m fomo.archive run 1099 1098 ...   # stream epochs (resumable)
    .venv/bin/python -m fomo.archive merge                # parts -> data_of/events/<date>/<HH>.jsonl.gz
    .venv/bin/python -m fomo.archive check                # compare with the Helius history (data_hist)

Output rows are identical in format to data/ (live) and data_hist/ (Helius), with rt = block time.
Resumable: progress (byte offset at a block boundary) is saved every PART_SLOTS slots.
"""
from __future__ import annotations

import argparse
import base64
import gzip
import json
import os
import sys
import time
import urllib.request
from collections import Counter
from pathlib import Path

import base58
import cbor2
import zstandard

from . import idl as _idl
from .backfill import decoder, write_rows

_b58 = base58.b58encode


class _B58Cached:
    """Drop-in for the base58 module inside fomo.idl: same output, cached (keys repeat a lot)."""
    def __init__(self):
        from functools import lru_cache
        self.b58encode = lru_cache(maxsize=1 << 18)(_b58)

    def __getattr__(self, k):
        return getattr(base58, k)


_idl.base58 = _B58Cached()
from .config import AMM, FOMO_RELAYER, PF_APP, PUMP, ROOT, ssl_context

OUT = ROOT / "data_of"
URL = "https://files.old-faithful.net/{e}/epoch-{e}.car"
PART_SLOTS = 3000               # ~10 min of chain; a part file + checkpoint each time
UA = {"User-Agent": "fomo-recorder"}
SUB_KEYS = {"pump": base58.b58decode(PUMP), "amm": base58.b58decode(AMM),
            "fomo": base58.b58decode(FOMO_RELAYER), "pfapp": base58.b58decode(PF_APP)}
LOG_NEEDLES = (PUMP.encode(), AMM.encode(), PF_APP.encode())
RELAYER = SUB_KEYS["fomo"]
DROP_KINDS = ("a", "x")  # 65% of rows; the step-2 test uses curve trades, creates, completes, app tags


# ---- resilient HTTP stream ----------------------------------------------------------------
class Stream:
    """Sequential reader of a URL from byte `off`; reconnects (Range) on any error."""

    def __init__(self, url: str, off: int = 0):
        self.url, self.off, self.r, self.fails = url, off, None, 0
        self.size = None  # total file size; an early clean close is NOT end of file
        for _ in range(10):
            try:
                req = urllib.request.Request(url, headers=UA, method="HEAD")
                with urllib.request.urlopen(req, context=ssl_context(), timeout=60) as r:
                    self.size = int(r.headers["Content-Length"])
                break
            except Exception:
                time.sleep(5)

    def _open(self):
        req = urllib.request.Request(self.url, headers={**UA, "Range": f"bytes={self.off}-"})
        self.r = urllib.request.urlopen(req, context=ssl_context(), timeout=60)
        cr = self.r.headers.get("Content-Range") or ""
        if "/" in cr and cr.rsplit("/", 1)[1].isdigit():
            self.size = int(cr.rsplit("/", 1)[1])

    def read(self, n: int) -> bytes:
        while True:
            try:
                if self.r is None:
                    if self.size is not None and self.off >= self.size:
                        return b""
                    self._open()
                b = self.r.read(n)
                if not b and (self.size is None or self.off < self.size):
                    raise EOFError(f"connection closed early at {self.off:,} of {self.size}")
                self.off += len(b)
                return b
            except Exception as e:
                self.fails += 1
                if self.fails > 200:
                    raise
                print(f"  stream error at {self.off:,}: {type(e).__name__} {str(e)[:80]} -> reconnect", flush=True)
                try:
                    self.r.close()
                except Exception:
                    pass
                self.r = None
                time.sleep(min(60, 2 * self.fails))


# ---- CAR / CBOR / protobuf / tx wire parsing ----------------------------------------------
def _uvarint(buf, i):
    b = buf[i]
    if b < 0x80:
        return b, i + 1
    x = s = 0
    while True:
        b = buf[i]
        i += 1
        x |= (b & 0x7F) << s
        if b < 0x80:
            return x, i
        s += 7


def _cid_len(buf, i):
    if buf[i] == 0x12 and buf[i + 1] == 0x20:
        return 34
    j = i
    for _ in range(3):
        _, j = _uvarint(buf, j)
    n, j = _uvarint(buf, j)
    return j + n - i


CID_PREFIX = b"\x01\x71\x12\x20"  # CIDv1, dag-cbor, sha2-256, 32-byte digest (every OF1 node)


def _find_boundary(buf: bytes, i: int) -> int | None:
    """First CAR section start at/after i: varint(len) + CID prefix, confirmed by 3 chained sections."""
    while True:
        p = buf.find(CID_PREFIX, i + 1)
        if p < 0:
            return None
        for vl in (1, 2, 3):
            q = p - vl
            if q < i:
                continue
            try:
                n, j = _uvarint(buf, q)
                if j != p or n < 40:
                    continue
                ok, r = True, q
                for _ in range(3):
                    n2, j2 = _uvarint(buf, r)
                    if buf[j2:j2 + 4] != CID_PREFIX:
                        ok = False
                        break
                    r = j2 + n2
                if ok:
                    return q
            except IndexError:
                return None
        i = p


def sections(stream: Stream, chunk=1 << 23, resync: bool = False):
    """Yield (abs_start, abs_end, cid, body) per CAR section. Skips the CAR header when starting at 0.
    resync=True: the stream starts at an arbitrary byte; skip to the first real section boundary."""
    buf = b""
    pos = 0
    base = stream.off  # absolute offset of buf[0]
    skip_header = stream.off == 0
    eof = False
    while True:
        if not eof:
            data = stream.read(chunk)
            if not data:
                eof = True
            base += pos
            buf = buf[pos:] + data
            pos = 0
        if resync:
            q = _find_boundary(buf, 0)
            if q is None:
                if eof:
                    return
                continue
            pos, resync = q, False
        while True:
            if len(buf) - pos < 11:
                break
            n, j = _uvarint(buf, pos)
            if j + n > len(buf):
                break
            start = base + pos
            sec = buf[j:j + n]
            pos = j + n
            if skip_header:
                skip_header = False
                continue
            cl = _cid_len(sec, 0)
            yield start, base + pos, sec[:cl], sec[cl:]
        if eof:
            return


def _kind(body: bytes) -> int:
    h = body[0]
    if 0x80 <= h <= 0x97:
        return body[1]
    return -1


def _meta_class():
    try:
        from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
    except ImportError:
        return None
    fd = descriptor_pb2.FileDescriptorProto(name="fomo_meta.proto", package="fomo", syntax="proto3")
    m = fd.message_type.add(name="Meta")
    F = descriptor_pb2.FieldDescriptorProto
    for name, num, label in (("err", 1, F.LABEL_OPTIONAL), ("logs", 6, F.LABEL_REPEATED),
                             ("lw", 12, F.LABEL_REPEATED), ("lr", 13, F.LABEL_REPEATED)):
        m.field.add(name=name, number=num, type=F.TYPE_BYTES, label=label)
    pool = descriptor_pool.DescriptorPool()
    pool.Add(fd)
    return message_factory.GetMessageClass(pool.FindMessageTypeByName("fomo.Meta"))


_Meta = _meta_class()


def proto_meta_fast(b: bytes):
    """Same result as proto_meta, parsed by the compiled protobuf library."""
    if _Meta is None:
        return proto_meta(b)
    m = _Meta.FromString(b)
    failed = len(b) > 0 and b[0] == 0x0A  # field 1 (err), length-delimited; fields are written in order
    return failed, [x.decode("utf-8", "replace") for x in m.logs], list(m.lw) + list(m.lr)


PROG_BYTES = (base58.b58decode(PUMP), base58.b58decode(AMM), base58.b58decode(PF_APP))


def surely_irrelevant(raw: bytes) -> bool:
    """Legacy-format tx (no address lookup tables) that doesn't list any of our programs: it cannot
    run them, so skip it without decompressing its metadata. (Votes are most of these.)"""
    if raw[0] == 0x81:
        return False
    try:
        ns, i = _cu16(raw, 0)
        i += 64 * ns
        if raw[i] & 0x80:
            return False  # versioned (v0): may load our programs from a lookup table
    except IndexError:
        return False
    return not any(pb in raw for pb in PROG_BYTES)


def proto_meta(b: bytes):
    """TransactionStatusMeta (solana storage-proto): err(1), log_messages(6), log_messages_none(11),
    loaded_writable(12), loaded_readonly(13). Returns (failed, logs, loaded_keys)."""
    i, n = 0, len(b)
    failed = False
    logs, loaded = [], []
    while i < n:
        key, i = _uvarint(b, i)
        f, wt = key >> 3, key & 7
        if f > 13:
            break
        if wt == 0:
            _, i = _uvarint(b, i)
        elif wt == 2:
            ln, i = _uvarint(b, i)
            v = b[i:i + ln]
            i += ln
            if f == 1:
                failed = True
            elif f == 6:
                logs.append(v.decode("utf-8", "replace"))
            elif f in (12, 13):
                loaded.append(bytes(v))
        elif wt == 1:
            i += 8
        elif wt == 5:
            i += 4
        else:
            raise ValueError(f"wire type {wt}")
    return failed, logs, loaded


def _cu16(b, i):
    x = s = 0
    while True:
        v = b[i]
        i += 1
        x |= (v & 0x7F) << s
        if v < 0x80:
            return x, i
        s += 7


def tx_keys(raw: bytes):
    """Solana wire tx -> (first signature base58, static account keys).
    Legacy/v0: signatures first. v1 (first byte 0x81): version, 3-byte header, u32 config mask, 32-byte
    blockhash, u8 #instructions, u8 #addresses, addresses, ..., signatures at the END (checked against
    Helius signatures on epoch 1099)."""
    if raw[0] == 0x81:
        nreq, naddr = raw[1], raw[41]
        keys = [raw[42 + 32 * k:74 + 32 * k] for k in range(naddr)]
        s0 = len(raw) - 64 * nreq
        return base58.b58encode(raw[s0:s0 + 64]).decode(), keys
    ns, i = _cu16(raw, 0)
    sig = raw[i:i + 64]
    i += 64 * ns
    if raw[i] & 0x80:
        i += 1
    i += 3
    nk, i = _cu16(raw, i)
    keys = [raw[i + 32 * k:i + 32 * k + 32] for k in range(nk)]
    return base58.b58encode(sig).decode(), keys


def frame_bytes(fr, frames: dict) -> bytes | None:
    """DataFrame -> full payload (follows `next` links among frames seen recently)."""
    data = fr[4]
    nxt = fr[5] if len(fr) > 5 else None
    if not nxt:
        return data
    parts = [data]
    todo = list(nxt)
    while todo:
        link = todo.pop(0)
        cid = link.value[1:] if hasattr(link, "value") else link
        f2 = frames.get(bytes(cid))
        if f2 is None:
            return None
        parts.append(f2[4])
        if len(f2) > 5 and f2[5]:
            todo[0:0] = list(f2[5])
    return b"".join(parts)


# ---- epoch runner -------------------------------------------------------------------------
def epoch_dir(e: int) -> Path:
    return OUT / "parts" / str(e)


def run_epoch(e: int, stop_bt: float | None = None, start: int | None = None, stop: int | None = None,
              tag: str = "", clean_start: bool = False) -> None:
    """Whole epoch, or one byte range of it (start/stop/tag) so several streams can split a file.
    A range that starts mid-file resyncs, then skips up to and including the first block node (that block
    belongs to the previous range, which stops right after processing the first block starting >= its stop)."""
    d = epoch_dir(e)
    d.mkdir(parents=True, exist_ok=True)
    prog_p = d / (f"progress_{tag}.json" if tag else "progress.json")
    fresh = not prog_p.exists()
    prog = json.loads(prog_p.read_text()) if not fresh else {"off": start or 0, "done": False, "stats": {},
                                                                     "start": start or 0, "stop": stop}
    if prog["done"]:
        print(f"epoch {e}{tag}: already done")
        return
    skipping = fresh and bool(start) and not clean_start   # mid-file start: drop the partial first block
    st = Counter(prog["stats"])
    stream = Stream(URL.format(e=e), prog["off"])
    dz = zstandard.ZstdDecompressor()
    dec = decoder()
    pending: dict[int, list] = {}      # slot -> [(sig, sub list, failed, logs)] until its block time is known
    frames: dict[bytes, list] = {}
    part_rows: list = []
    part_first = None
    last_block_end = prog["off"]
    t0, off0 = time.time(), prog["off"]

    def flush(final=False):
        nonlocal part_rows, part_first
        if part_rows or final:
            if part_rows:
                write_rows(d / f"{part_first}.jsonl.gz", part_rows)
            prog.update(off=last_block_end, stats=dict(st), done=final)
            tmp = prog_p.with_suffix(".tmp")
            tmp.write_text(json.dumps(prog))
            os.replace(tmp, prog_p)
        part_rows, part_first = [], None

    for sec_start, end, cid, body in sections(stream, resync=skipping):
        k = _kind(body)
        if skipping:
            if k == 2:  # first block node: belongs to the previous range
                skipping = False
                pending.clear()
                frames.clear()
                last_block_end = end
            continue
        if k == 0:
            st["tx"] += 1
            n = cbor2.loads(body)
            raw0 = frame_bytes(n[1], frames)
            if raw0 is not None and surely_irrelevant(raw0):
                continue
            md = frame_bytes(n[2], frames)
            if md is None:
                st["tx_missing_frame"] += 1
                continue
            try:
                meta = dz.decompress(md, max_output_size=1 << 26) if md[:4] == b"\x28\xb5\x2f\xfd" else md
            except Exception:
                st["zstd_err"] += 1
                continue
            if not any(x in meta for x in LOG_NEEDLES):
                continue  # no pump / PumpSwap / pf-app program ran -> no curve or AMM events to decode
            raw = frame_bytes(n[1], frames)
            if raw is None:
                st["tx_missing_frame"] += 1
                continue
            try:
                failed, logs, loaded = proto_meta_fast(meta)
            except Exception:
                st["proto_err"] += 1
                continue
            try:
                sig, keys = tx_keys(raw)
            except Exception:
                st["tx_parse_err"] += 1  # a wire format we don't read; counted so losses are visible
                continue
            ks = set(keys) | set(loaded)
            subs = [s for s, kb in SUB_KEYS.items() if kb in ks]
            if not subs:
                continue
            st["tx_kept"] += 1
            pending.setdefault(n[3], []).append((sig, subs, failed, logs, n[4] if len(n) > 4 else None))
        elif k == 6:
            frames[bytes(cid)] = cbor2.loads(body)
        elif k == 2:
            b = cbor2.loads(body)
            slot, bt = b[1], b[4][1]
            st["blocks"] += 1
            txs = pending.pop(slot, [])
            txs.sort(key=lambda x: (x[4] is None, x[4] or 0))
            dec.store.rows.clear()
            for sig, subs, failed, logs, _ in txs:
                for sub in subs:
                    dec.on_message(sub, {"signature": sig, "err": "x" if failed else None, "logs": logs},
                                   slot, float(bt), 0)
            kept = []
            for r in dec.store.rows:
                if r["k"] in DROP_KINDS:  # PumpSwap trades / non-pump crowd txs: unused by the test
                    st[f"dropped_{r['k']}"] += 1
                    if r.get("src") in ("fomo", "pfapp"):  # keep the app tag (dataset reads it)
                        kept.append({"k": "g", "s": r["s"], "src": r["src"]})
                    continue
                kept.append(r)
            for r in kept:
                r["rt"] = int(bt * 1000)
            if kept:
                if part_first is None:
                    part_first = slot
                part_rows.extend(kept)
            st["rows"] += len(kept)
            frames.clear()
            if pending and min(pending) < slot - 50:
                st["orphan_slots"] += sum(1 for s in pending if s < slot - 50)
                for s in [s for s in pending if s < slot - 50]:
                    pending.pop(s)
            last_block_end = end
            prog["last_slot"], prog["last_bt"] = slot, bt
            if prog.get("first_slot") is None:
                prog["first_slot"] = slot
            if stop is not None and sec_start >= stop:
                flush(final=True)
                print(f"epoch {e}{tag}: range done at {end:,} {dict(st)}", flush=True)
                return
            if stop_bt and bt >= stop_bt:
                flush()
                print(f"epoch {e}: stopped at block time {bt} as asked {dict(st)}", flush=True)
                return
            if st["blocks"] % PART_SLOTS == 0:
                flush()
                el = time.time() - t0
                print(f"epoch {e}: slot {slot} ({time.strftime('%m-%d %H:%M', time.gmtime(bt))} UTC) "
                      f"{(end - off0) / 1e9:.1f} GB in {el / 60:.1f} min = {(end - off0) / el / 1e6:.0f} MB/s | "
                      f"kept {st['tx_kept']:,} of {st['tx']:,} txs, rows {st['rows']:,}", flush=True)
    flush(final=True)
    print(f"epoch {e}: DONE {dict(st)}", flush=True)


# ---- merge into hour files ----------------------------------------------------------------
def merge() -> None:
    """Stream every part (epochs ascending, parts in slot order) into hour files. Constant memory."""
    from .backfill import hour_path
    open_: dict[int, object] = {}
    written: set[int] = set()
    n = 0
    epochs = sorted(int(p.name) for p in (OUT / "parts").iterdir() if p.is_dir())
    for e in epochs:
        for p in sorted(epoch_dir(e).glob("*.jsonl.gz"), key=lambda q: int(q.name.split(".")[0])):
            with gzip.open(p, "rt") as f:
                for line in f:
                    h = json.loads(line)["rt"] // 3_600_000 * 3600
                    w = open_.get(h)
                    if w is None:
                        path = hour_path(OUT, h)
                        path.parent.mkdir(parents=True, exist_ok=True)
                        w = open_[h] = gzip.open(path, "at" if h in written else "wt", compresslevel=6)
                        written.add(h)
                    w.write(line)
                    n += 1
            for h in [h for h in open_ if h < max(open_) - 7200]:  # block times only move forward
                open_.pop(h).close()
    for w in open_.values():
        w.close()
    print(f"merged {n:,} rows into {len(written)} hour files")


# ---- import days processed on GitHub Actions (private repo, see data_of/cloud_jobs.json) ---------
CLOUD_REPO = "rohanreddy2025-cloud/fomo-archive"


def import_cloud(e: int) -> bool:
    """Download epoch e's result tar from the release, unpack into parts/e, and write progress.json only
    if every byte range finished. Returns True when the epoch is complete."""
    import glob
    import shutil
    import subprocess
    import tarfile
    tmp = OUT / "cloud_tmp" / str(e)
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    subprocess.run(["gh", "release", "download", f"epoch-{e}", "-R", CLOUD_REPO, "-p", f"epoch-{e}*.tar.part*",
                    "-D", str(tmp)], check=True)
    groups = {}
    for part in sorted(glob.glob(str(tmp / f"epoch-{e}*.tar.part*"))):
        groups.setdefault(part.rsplit(".tar.part", 1)[0], []).append(part)
    for g, parts in groups.items():          # one tar per cloud job
        tar_p = tmp / (Path(g).name + ".tar")
        with open(tar_p, "wb") as out:
            for part in parts:
                with open(part, "rb") as f:
                    shutil.copyfileobj(f, out)
        with tarfile.open(tar_p) as t:
            bad = [n for n in t.getnames() if n.startswith("/") or ".." in n.split("/") or not n.startswith(f"{e}")]
            if bad:
                raise SystemExit(f"unexpected paths in tar: {bad[:3]}")
            t.extractall(OUT / "parts", filter="data")
    shutil.rmtree(tmp, ignore_errors=True)
    return finalize(e)


def coverage(e: int):
    """Byte coverage of epoch e from all progress files (local single stream + cloud byte ranges).
    Returns (complete, gaps, interval progress dicts)."""
    d = epoch_dir(e)
    size = Stream(URL.format(e=e), 0).size
    ivs = []
    main = d / "progress.json"
    if main.exists():
        m = json.loads(main.read_text())
        if not m.get("cloud") and not m.get("assembled"):
            ivs.append((0, size if m["done"] else m["off"], m))
        elif m.get("cloud") and not m.get("assembled"):
            ivs.append((0, m["off"], m))  # local single-stream work done before handing the rest to the cloud
    for f in d.glob("progress_*.json"):
        p = json.loads(f.read_text())
        end = size if (p["done"] and p["stop"] is None) else p["off"]  # done ranges end past their stop
        ivs.append((p["start"], end, p))
    ivs.sort(key=lambda t: t[0])
    reach, gaps = 0, []
    for st_, en, _ in ivs:
        if st_ > reach:
            gaps.append((reach, st_))
        reach = max(reach, en)
    if reach < size:
        gaps.append((reach, size))
    return not gaps, gaps, [p for *_, p in ivs]


def finalize(e: int) -> bool:
    """If epoch e is fully covered, write the progress.json the engine reads (done + last slot)."""
    ok, gaps, progs = coverage(e)
    if not ok:
        print(f"epoch {e}: {len(gaps)} gaps, {sum(b - a for a, b in gaps) / 1e9:.1f} GB missing")
        return False
    d = epoch_dir(e)
    last = max(progs, key=lambda p: p.get("last_slot") or 0)
    stats = Counter()
    for p in progs:
        stats.update(p.get("stats", {}))
    (d / "progress.json").write_text(json.dumps({"off": last["off"], "done": True, "assembled": True,
                                                  "last_slot": last["last_slot"], "last_bt": last["last_bt"],
                                                  "stats": dict(stats)}))
    print(f"epoch {e}: imported, last slot {last['last_slot']}, {dict(stats)}")
    return True


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=["run", "merge", "range", "import", "iv"])
    ap.add_argument("--start", type=int, default=0, help="iv mode: interval start byte")
    ap.add_argument("--stop", type=int, default=-1, help="iv mode: interval stop byte (-1 = end of file)")
    ap.add_argument("--clean", type=int, default=0, help="iv mode: 1 if start is a block boundary")
    ap.add_argument("--tag", default="", help="iv mode: progress-file tag")
    ap.add_argument("epochs", nargs="*", type=int)
    ap.add_argument("--k", type=int, default=0, help="range mode: this range's index")
    ap.add_argument("--n", type=int, default=1, help="range mode: number of ranges")
    ap.add_argument("--off", type=int, default=0, help="range mode: start of the part still to do (a block boundary)")
    a = ap.parse_args()
    if a.what == "iv":
        run_epoch(a.epochs[0], start=a.start, stop=None if a.stop < 0 else a.stop, tag=a.tag,
                  clean_start=bool(a.clean))
        return
    if a.what == "range":
        e = a.epochs[0]
        size = Stream(URL.format(e=e), 0).size
        cuts = [a.off + (size - a.off) * i // a.n for i in range(a.n)] + [None]
        run_epoch(e, start=cuts[a.k], stop=cuts[a.k + 1], tag=f"r{a.k}of{a.n}", clean_start=a.k == 0)
        return
    if a.what == "import":
        for e in a.epochs:
            import_cloud(e)
        return
    if a.what == "run":
        for e in a.epochs:
            run_epoch(e)
    else:
        merge()


if __name__ == "__main__":
    main()
