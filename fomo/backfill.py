"""History download for the step-2b test (plans/step2-rulebook.md, "Step 2b").

Pulls past transactions from Helius `getTransactionsForAddress` and runs them through the SAME
decoder as the live recorder, writing the same row format into data_hist/ (or data_hist_val/).

    .venv/bin/python -m fomo.backfill validate    # re-download a live-recorded hour, compare
    .venv/bin/python -m fomo.backfill crowd       # fomo + pump.fun-app txs, 7 days
    .venv/bin/python -m fomo.backfill windows     # every coin's trades around candidate triggers
    .venv/bin/python -m fomo.backfill prices      # SOL/USD per minute (Coinbase candles)

Resumable: finished hours are files on disk; rerun the same command after an interruption.
Credit-capped: stops before Helius usage (recorder backup + this) passes CREDIT_CAP.
"""
from __future__ import annotations

import argparse
import calendar
import gzip
import json
import os
import random
import threading
import time
import urllib.error
import urllib.request
from collections import Counter, OrderedDict, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from .config import AMM, DATA, FOMO_RELAYER, IDL_DIR, PF_APP, PUMP, ROOT, helius_http, ssl_context
from .idl import IDL
from .recorder import Recorder

HIST = ROOT / "data_hist"
VAL = ROOT / "data_hist_val"
H_START = calendar.timegm((2026, 11, 26, 12, 0, 0))  # 60 h: what the free credits covered (rulebook log)
H_END = calendar.timegm((2026, 11, 29, 0, 0, 0))
VAL_HOUR = calendar.timegm((2026, 11, 29, 11, 0, 0))  # a finished, gap-free live hour
CROWD = (("fomo", FOMO_RELAYER), ("pfapp", PF_APP))
RARE = ("F2", "F3", "P2", "P3", "F-top", "P-top")
WIN_BEFORE, WIN_AFTER = 120, 200
CREDITS_PER_CALL = 10          # Helius docs: full-detail getTransactionsForAddress = 10 credits / call
CREDIT_CAP = 750_000           # recorder websocket backup + history; leaves ~250k of the free 1M
WINDOW_RESERVE = 60_000        # the crowd phase stops early enough to leave this for coin windows
WORKERS = 6
UA = {"Content-Type": "application/json", "User-Agent": "fomo-recorder"}


class Budget:
    def ws_credits(self) -> int:
        try:
            return int(json.loads((DATA / "status.json").read_text()).get("helius_ws_credits_month", 0))
        except Exception:
            return 0

    def __init__(self, root: Path, reserve: int = 0):
        self.path = root / "credits.json"
        self.lock = threading.Lock()
        self.used = json.loads(self.path.read_text())["credits"] if self.path.exists() else 0
        self.calls = 0
        self.reserve = reserve

    def spend(self) -> None:
        with self.lock:
            if self.used + self.ws_credits() + CREDITS_PER_CALL > CREDIT_CAP - self.reserve:
                raise BudgetExhausted(f"credit cap reached ({self.used:,} history + {self.ws_credits():,} recorder)")
            self.used += CREDITS_PER_CALL
            self.calls += 1
            if self.calls % 50 == 0:
                self.save()

    def save(self) -> None:
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"credits": self.used}))
        os.replace(tmp, self.path)


class BudgetExhausted(Exception):
    pass


_ctx = ssl_context()
_url = helius_http()


def _rpc(params: list, budget: Budget) -> dict:
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "getTransactionsForAddress", "params": params}).encode()
    for attempt in range(8):
        budget.spend()
        try:
            req = urllib.request.Request(_url, data=body, headers=UA)
            r = json.loads(urllib.request.urlopen(req, context=_ctx, timeout=90).read())
            if "error" in r:
                if r["error"].get("code") in (-32429, 429, -32603, -32000) and attempt < 7:
                    time.sleep(min(30, 2 ** attempt) + random.random())
                    continue
                raise RuntimeError(r["error"].get("message", str(r["error"]))[:200])
            return r["result"]
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and attempt < 7:
                time.sleep(min(30, 2 ** attempt) + random.random())
                continue
            raise RuntimeError(f"HTTP {e.code}")
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            if attempt < 7:
                time.sleep(min(30, 2 ** attempt) + random.random())
                continue
            raise RuntimeError(f"network: {e}")
    raise RuntimeError("retries exhausted")


def fetch(address: str, t0: int, t1: int, budget: Budget, limit: int = 100, asc_first_only: bool = False):
    """All successful txs mentioning `address` with t0 <= blockTime < t1, oldest first."""
    opts = {"transactionDetails": "full", "limit": limit, "sortOrder": "asc", "maxSupportedTransactionVersion": 1,
            "filters": {"status": "succeeded"}}
    if not asc_first_only:
        opts["filters"]["blockTime"] = {"gte": int(t0), "lt": int(t1)}
    token = None
    while True:
        if token:
            opts["paginationToken"] = token
        res = _rpc([address, opts], budget)
        for tx in res.get("data", []):
            yield tx
        token = res.get("paginationToken")
        if not token or not res.get("data") or asc_first_only:
            return


class _Sink:
    def __init__(self):
        self.rows: list[dict] = []

    def write(self, row: dict) -> None:
        self.rows.append(row)


def decoder() -> Recorder:
    """The live recorder's on_message, without its feed / files / background tasks."""
    r = Recorder.__new__(Recorder)
    r.pump, r.amm = IDL(IDL_DIR / "pump.json"), IDL(IDL_DIR / "pump_amm.json")
    r.store, r.poolsf = _Sink(), _Sink()
    r.seen, r.minute, r.lat = OrderedDict(), Counter(), []
    r.pools, r.pool_pending, r.paused_disk = set(), set(), False
    return r


def feed_tx(dec: Recorder, sub: str, tx: dict) -> None:
    meta = tx.get("meta") or {}
    value = {"signature": tx["transaction"]["signatures"][0], "err": meta.get("err"),
             "logs": meta.get("logMessages") or []}
    dec.on_message(sub, value, tx["slot"], float(tx.get("blockTime") or 0), 0)


def write_rows(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with gzip.open(tmp, "wt", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, separators=(",", ":")))
            f.write("\n")
    os.replace(tmp, path)


def hour_path(root: Path, h: int, tag: str = "") -> Path:
    t = time.gmtime(h)
    return root / "events" / time.strftime("%Y-%m-%d", t) / f"{time.strftime('%H', t)}{tag}.jsonl.gz"


# ---- crowd ------------------------------------------------------------------------------
def crowd_hour(root: Path, h: int, budget: Budget) -> tuple[int, int]:
    out = hour_path(root, h)
    if out.exists():
        return 0, 0
    dec = decoder()
    n = 0
    for sub, addr in CROWD:
        for tx in fetch(addr, h, h + 3600, budget):
            feed_tx(dec, sub, tx)
            n += 1
    rows = sorted(dec.store.rows, key=lambda r: r["sl"])  # stable: keeps in-tx and in-slot order
    write_rows(out, rows)
    return n, len(rows)


def run_hours(root: Path, hours: list[int], budget: Budget) -> None:
    t_start = time.time()
    done = [0]
    with ThreadPoolExecutor(WORKERS) as ex:
        futs = {ex.submit(crowd_hour, root, h, budget): h for h in hours}
        for f in futs:
            h = futs[f]
            try:
                n, rows = f.result()
            except BudgetExhausted as e:
                print("STOP:", e)
                ex.shutdown(cancel_futures=True)
                break
            except Exception as e:
                print(f"{time.strftime('%m-%d %H:00', time.gmtime(h))} FAILED: {e} (rerun to retry)")
                continue
            done[0] += 1
            print(f"{time.strftime('%m-%d %H:00', time.gmtime(h))}: {n:,} txs -> {rows:,} rows | "
                  f"{done[0]}/{len(hours)} hours, credits used {budget.used:,}, {time.time() - t_start:.0f}s", flush=True)
    budget.save()


# ---- coin windows -----------------------------------------------------------------------
def candidate_windows(root: Path, t0: float, t1: float) -> dict[str, list[list[float]]]:
    from . import engine as E
    from .dataset import load
    d = load(data=root, window=(t0, t1), verbose=False)
    a = E.Arrays(d)
    tr = E.find_triggers(a)
    tr = tr[tr["trig"].isin(RARE)]
    wins: dict[str, list[list[float]]] = defaultdict(list)
    for c, t in sorted(zip(tr["coin"], tr["t0"]), key=lambda x: (x[0], x[1])):
        m = d.coin_mint[c]
        lo, hi = t - WIN_BEFORE, t + WIN_AFTER
        if wins[m] and lo <= wins[m][-1][1]:
            wins[m][-1][1] = max(wins[m][-1][1], hi)
        else:
            wins[m].append([lo, hi])
    return wins


def window_job(root: Path, mint: str, spans: list[list[float]], budget: Budget) -> dict:
    dec = decoder()
    n = 0
    for lo, hi in spans:
        for tx in fetch(mint, int(lo), int(hi) + 1, budget):
            feed_tx(dec, "pump", tx)
            n += 1
    for tx in fetch(mint, 0, 0, budget, limit=1, asc_first_only=True):  # the coin's first tx = its launch
        feed_tx(dec, "pump", tx)
    return {"mint": mint, "rows": dec.store.rows, "txs": n}


def run_windows(root: Path, t0: float, t1: float, budget: Budget) -> None:
    done_path = root / "windows_done.jsonl"
    done = set()
    if done_path.exists():
        done = {json.loads(l)["mint"] for l in done_path.read_text().splitlines() if l.strip()}
    wins = candidate_windows(root, t0, t1)
    todo = [(m, s) for m, s in wins.items() if m not in done]
    print(f"{len(wins):,} coins with candidate triggers, {sum(len(s) for s in wins.values()):,} windows; "
          f"{len(todo):,} coins left to fetch", flush=True)
    t_start = time.time()
    fails = 0
    with ThreadPoolExecutor(WORKERS) as ex, open(done_path, "a") as dl, open(root / "windows_failed.jsonl", "a") as fl:
        futs = {ex.submit(window_job, root, m, s, budget): (m, s) for m, s in todo}
        for k, f in enumerate(futs):
            m, spans = futs[f]
            try:
                res = f.result()
            except BudgetExhausted as e:
                print("STOP:", e)
                ex.shutdown(cancel_futures=True)
                break
            except Exception as e:
                fails += 1
                fl.write(json.dumps({"mint": m, "spans": spans, "err": str(e)}) + "\n")
                fl.flush()
                continue
            # one file per coin keeps writes atomic and resumable
            write_rows(root / "events_win" / f"{m}.jsonl.gz", res["rows"])
            dl.write(json.dumps({"mint": m, "txs": res["txs"], "spans": spans}) + "\n")
            dl.flush()
            if (k + 1) % 50 == 0:
                print(f"{k + 1:,}/{len(todo):,} coins, credits used {budget.used:,}, fails {fails}, "
                      f"{time.time() - t_start:.0f}s", flush=True)
    budget.save()
    merge_windows(root, t0)


def merge_windows(root: Path, first_hour: int) -> None:
    """Fold per-coin window files into hourly files (<HH>.win.jsonl.gz) that the loader reads.
    Launch rows from before the period go into its first hour, so coin age stays known (the
    loader reads a launch's block time `ts`, not the hour it is filed under)."""
    by_hour: dict[int, list[dict]] = defaultdict(list)
    for old in (root / "events").glob("*/*.win.jsonl.gz"):
        old.unlink()
    for p in sorted((root / "events_win").glob("*.jsonl.gz")):
        with gzip.open(p, "rt") as f:
            for line in f:
                r = json.loads(line)
                h = int(r["rt"] // 3_600_000) * 3600
                if r["k"] == "c" and h < first_hour:
                    h = first_hour
                by_hour[h].append(r)
    for h, rows in by_hour.items():
        rows.sort(key=lambda r: r["sl"])
        write_rows(hour_path(root, h, ".win"), rows)
    for p in (root / "cache").glob("*.win_*.parquet") if (root / "cache").exists() else []:
        p.unlink()  # stale parsed copies
    print(f"merged window rows into {len(by_hour)} hourly files")


# ---- prices -----------------------------------------------------------------------------
def prices(root: Path, t0: int, t1: int) -> None:
    out = []
    step = 300 * 60
    for s in range(t0 - 3600, t1 + 3600, step):
        e = min(s + step, t1 + 3600)
        iso = lambda x: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(x))
        url = (f"https://api.exchange.coinbase.com/products/SOL-USD/candles?granularity=60"
               f"&start={iso(s)}&end={iso(e)}")
        req = urllib.request.Request(url, headers={"User-Agent": "fomo-recorder"})
        rows = json.loads(urllib.request.urlopen(req, context=_ctx, timeout=30).read())
        out += [{"t": r[0] + 60, "sol_usd": r[4]} for r in rows]  # candle close, at candle end
        time.sleep(0.3)
    out = sorted({r["t"]: r for r in out}.values(), key=lambda r: r["t"])
    (root / "prices.jsonl").write_text("".join(json.dumps(r) + "\n" for r in out))
    print(f"{len(out):,} minute prices, {out[0]['sol_usd']}..{out[-1]['sol_usd']}")


# ---- validation against the live recording ----------------------------------------------
def _rows(paths) -> list[dict]:
    out = []
    for p in paths:
        op = gzip.open if p.suffix == ".gz" else open
        with op(p, "rt") as f:
            for line in f:
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return out


def _crowd_keys(rows, lo, hi, gaps):
    crowd = {r["s"] for r in rows if r.get("src") in ("fomo", "pfapp")}
    return {(r["s"], r["m"], r["vs"], r["vt"]) for r in rows
            if r["k"] == "t" and r["s"] in crowd and lo <= (r.get("ts") or 0) < hi
            and not any(g0 - 2 <= r["ts"] <= g1 + 2 for g0, g1 in gaps)}


def validate() -> None:
    budget = Budget(VAL)
    VAL.mkdir(exist_ok=True)
    (VAL / "prices.jsonl").write_text((DATA / "prices.jsonl").read_text())
    h = VAL_HOUR
    n, rows = crowd_hour(VAL, h, budget)
    print(f"validation hour {time.strftime('%Y-%m-%d %H:00', time.gmtime(h))} UTC: {n:,} crowd txs, "
          f"{budget.calls} calls, {budget.used:,} credits so far")
    live = _rows(sorted((DATA / "events").glob(f"{time.strftime('%Y-%m-%d', time.gmtime(h))}/"
                                              f"{time.strftime('%H', time.gmtime(h))}.jsonl*")))
    gaps = [(json.loads(l)["from"], json.loads(l)["to"]) for l in (DATA / "gaps.jsonl").read_text().splitlines()
            if '"secs"' in l]
    hist = _rows([hour_path(VAL, h)])
    lk, hk = _crowd_keys(live, h, h + 3600, gaps), _crowd_keys(hist, h, h + 3600, gaps)
    print(f"crowd curve trades: live {len(lk):,}, history {len(hk):,}, both {len(lk & hk):,} "
          f"-> live found in history {len(lk & hk) / max(1, len(lk)):.2%}, history found live "
          f"{len(lk & hk) / max(1, len(hk)):.2%}")
    # coin windows: candidate triggers in that hour, all curve trades in each window
    from fomo.dataset import load
    wins = candidate_windows(VAL, h, h + 3600)
    sample = list(wins.items())[:25]
    (VAL / "windows_done.jsonl").unlink(missing_ok=True)
    ok = tot = 0
    for m, spans in sample:
        res = window_job(VAL, m, spans, budget)
        write_rows(VAL / "events_win" / f"{m}.jsonl.gz", res["rows"])
        with open(VAL / "windows_done.jsonl", "a") as dl:
            dl.write(json.dumps({"mint": m, "txs": res["txs"], "spans": spans}) + "\n")
        hk2 = {(r["s"], r["vs"], r["vt"]) for r in res["rows"] if r["k"] == "t" and r["m"] == m
               and any(lo <= (r.get("ts") or 0) <= hi for lo, hi in spans)}
        lk2 = {(r["s"], r["vs"], r["vt"]) for r in live if r["k"] == "t" and r["m"] == m
               and any(lo + 1 <= (r.get("ts") or 0) <= hi - 1 for lo, hi in spans)
               and not any(g0 - 2 <= r["ts"] <= g1 + 2 for g0, g1 in gaps)}
        ok += len(lk2 & hk2)
        tot += len(lk2)
    budget.save()
    merge_windows(VAL, h)
    print(f"coin windows ({len(sample)} coins): live trades found in history {ok:,}/{tot:,} = {ok / max(1, tot):.2%}")
    crowd_match = len(lk & hk) / max(1, len(lk))
    win_match = ok / max(1, tot)
    (VAL / "validation.json").write_text(json.dumps({
        "hour": h, "crowd_live": len(lk), "crowd_match": crowd_match, "win_live": tot, "win_match": win_match,
        "passed": bool(crowd_match >= 0.99 and win_match >= 0.99 and tot >= 100)}))
    print(f"total calls {budget.calls}, credits {budget.used:,}; crowd txs/hour {n:,} "
          f"-> 7 days of crowd ≈ {n * 168 / 100 * CREDITS_PER_CALL:,.0f} credits")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=["validate", "crowd", "windows", "prices"])
    a = ap.parse_args()
    if not _url:
        raise SystemExit("no HELIUS_KEY in .env")
    if a.what == "validate":
        validate()
    elif a.what == "crowd":
        HIST.mkdir(exist_ok=True)
        # newest hours first: if credits run out, what we have is one unbroken recent block
        run_hours(HIST, list(range(H_END - 3600, H_START - 1, -3600)), Budget(HIST, reserve=WINDOW_RESERVE))
    elif a.what == "windows":
        run_windows(HIST, H_START, H_END, Budget(HIST))
    elif a.what == "prices":
        HIST.mkdir(exist_ok=True)
        prices(HIST, H_START, H_END)


if __name__ == "__main__":
    main()
