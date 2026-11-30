"""Step 1: the live recorder.

Records every successful pump.fun (bonding curve) and PumpSwap trade, coin launch and
graduation, tags which app each tx came through (fomo relayer, pump.fun mobile app,
other top-level programs), and logs SOL/USD, pool->coin mappings, feed gaps and health.

Run:  .venv/bin/python -m fomo.recorder      (normally via bin/recorder start)
"""
from __future__ import annotations

import asyncio
import base64
import json
import logging
import shutil
import signal
import ssl
import time
import urllib.request
from collections import Counter, OrderedDict
from pathlib import Path

from .config import (AMM, BORING_PROGRAMS, DATA, IDL_DIR, NULL_KEY, PUMP, SUBS, WSOL,
                     endpoints, helius_http, ssl_context)
from .feed import Feed, HeliusUsage
from .idl import IDL
from .logs import parse_logs
from .store import HourlyStore, JsonlAppender

log = logging.getLogger("recorder")

MIN_FREE_DISK_BYTES = 8e9
SEEN_MAX = 400_000
PUBLIC_HTTP = "https://api.mainnet-beta.solana.com"


# ---------------------------------------------------------------------------
# Row builders (short keys keep ~4 GB/day of data manageable)
# ---------------------------------------------------------------------------
def trade_row(f: dict, base: dict) -> dict:
    r = {"k": "t", **base, "ts": f.get("timestamp"), "m": f.get("mint"), "b": 1 if f.get("is_buy") else 0,
         "sol": f.get("sol_amount"), "tok": f.get("token_amount"), "u": f.get("user"),
         "vs": f.get("virtual_sol_reserves"), "vt": f.get("virtual_token_reserves"),
         "rs": f.get("real_sol_reserves"), "rtk": f.get("real_token_reserves"),
         "fb": f.get("fee_basis_points"), "cfb": f.get("creator_fee_basis_points"),
         "cr": f.get("creator"), "ix": f.get("ix_name")}
    qm = f.get("quote_mint")
    if qm and qm not in (NULL_KEY, WSOL):
        r.update(qm=qm, qa=f.get("quote_amount"), vq=f.get("virtual_quote_reserves"), rq=f.get("real_quote_reserves"))
    if f.get("mayhem_mode"):
        r["mm"] = 1
    return r


def amm_row(name: str, f: dict, base: dict) -> dict:
    buy = name == "BuyEvent"
    r = {"k": "a", **base, "ts": f.get("timestamp"), "pool": f.get("pool"), "b": 1 if buy else 0,
         "base": f.get("base_amount_out") if buy else f.get("base_amount_in"),
         "quote": f.get("quote_amount_in") if buy else f.get("quote_amount_out"),
         "uq": f.get("user_quote_amount_in") if buy else f.get("user_quote_amount_out"),
         "pb": f.get("pool_base_token_reserves"), "pq": f.get("pool_quote_token_reserves"),
         "u": f.get("user"), "lfb": f.get("lp_fee_basis_points"), "pfb": f.get("protocol_fee_basis_points"),
         "cfb": f.get("coin_creator_fee_basis_points")}
    if buy:
        r["ix"] = f.get("ix_name")
    return r


def create_row(f: dict, base: dict) -> dict:
    r = {"k": "c", **base, "ts": f.get("timestamp"), "m": f.get("mint"), "name": f.get("name"),
         "sym": f.get("symbol"), "cr": f.get("creator"), "u": f.get("user"), "tp": f.get("token_program"),
         "vt": f.get("virtual_token_reserves"), "vs": f.get("virtual_sol_reserves"),
         "rtk": f.get("real_token_reserves"), "sup": f.get("token_total_supply"), "cfb": f.get("creator_fee_bps")}
    qm = f.get("quote_mint")
    if qm and qm not in (NULL_KEY, WSOL):
        r.update(qm=qm, vq=f.get("virtual_quote_reserves"))
    if f.get("is_mayhem_mode"):
        r["mm"] = 1
    return r


def complete_row(f: dict, base: dict) -> dict:
    return {"k": "f", **base, "ts": f.get("timestamp"), "m": f.get("mint"), "u": f.get("user")}


def pool_row(f: dict, base: dict) -> dict:
    return {"k": "P", **base, "ts": f.get("timestamp"), "pool": f.get("pool"), "bm": f.get("base_mint"),
            "qm": f.get("quote_mint"), "cr": f.get("creator"), "cc": f.get("coin_creator"),
            "pb": f.get("pool_base_amount"), "pq": f.get("pool_quote_amount")}


# ---------------------------------------------------------------------------
class Recorder:
    def __init__(self, data_dir: Path = DATA):
        self.data = data_dir
        self.pump = IDL(IDL_DIR / "pump.json")
        self.amm = IDL(IDL_DIR / "pump_amm.json")
        self.store = HourlyStore(data_dir / "events")
        self.gaps = JsonlAppender(data_dir / "gaps.jsonl")
        self.prices = JsonlAppender(data_dir / "prices.jsonl")
        self.poolsf = JsonlAppender(data_dir / "pools.jsonl")
        self.statsf = JsonlAppender(data_dir / "stats.jsonl")
        self.usage = HeliusUsage(data_dir / "helius_usage.json")
        self.seen: OrderedDict[str, str] = OrderedDict()
        self.minute = Counter()
        self.total = Counter()
        self.lat: list[float] = []
        self.pools: set[str] = set()
        self.pool_pending: set[str] = set()
        self._load_pools()
        self.paused_disk = False
        self.started = time.time()
        self.last_price: float | None = None
        self.ctx: ssl.SSLContext = ssl_context()
        self.feed = Feed(endpoints(), SUBS, self.on_message, self.usage, self.gaps.write)

    def _load_pools(self) -> None:
        p = self.data / "pools.jsonl"
        if p.exists():
            for line in p.read_text().splitlines():
                try:
                    self.pools.add(json.loads(line)["pool"])
                except Exception:
                    pass

    # -- hot path -----------------------------------------------------------
    def on_message(self, sub: str, value: dict, slot: int, now: float, nbytes: int) -> None:
        m = self.minute
        m[f"msg_{sub}"] += 1
        m["bytes"] += nbytes
        if value.get("err") is not None:
            m[f"failed_{sub}"] += 1
            return
        sig = value["signature"]
        first_src = self.seen.get(sig)
        if first_src is not None:
            if first_src != sub:  # same tx seen through another subscription -> tag row
                self._write({"k": "g", "s": sig, "src": sub})
            return
        self.seen[sig] = sub
        if len(self.seen) > SEEN_MAX:
            self.seen.popitem(last=False)

        top, datas, truncated = parse_logs(value.get("logs") or [])
        progs = [p for p in dict.fromkeys(top) if p not in BORING_PROGRAMS]
        base = {"s": sig, "sl": slot, "rt": int(now * 1000)}
        first = True
        for emitter, b64 in datas:
            if emitter == PUMP:
                idl = self.pump
            elif emitter == AMM:
                idl = self.amm
            else:
                continue
            try:
                name, f, complete = idl.decode_event(base64.b64decode(b64))
            except Exception:
                m["decode_error"] += 1
                continue
            if name is None:
                m["unknown_event"] += 1
                continue
            if not complete:
                m["partial_event"] += 1
            if name == "TradeEvent":
                row = trade_row(f, base)
            elif name in ("BuyEvent", "SellEvent"):
                row = amm_row(name, f, base)
                pool = row["pool"]
                if pool and pool not in self.pools:
                    self.pool_pending.add(pool)
            elif name == "CreateEvent":
                row = create_row(f, base)
            elif name == "CompleteEvent":
                row = complete_row(f, base)
            elif name == "CreatePoolEvent":
                row = pool_row(f, base)
                self._remember_pool(row["pool"], row["bm"], row["qm"], row["cr"], row["cc"], "event")
            else:
                m[f"other_{name}"] += 1
                continue
            if first:
                row["src"] = sub
                row["p"] = progs
                if truncated:
                    row["tr"] = 1
                first = False
            ts = row.get("ts")
            if ts and len(self.lat) < 20000:
                self.lat.append(now - ts)
            m[f"ev_{row['k']}"] += 1
            self._write(row)
        if first and sub in ("fomo", "pfapp"):
            # crowd tx with no pump/PumpSwap event (e.g. fomo trade on another DEX). For the
            # pump/amm subs these are sniper bots touching the program without trading
            # (~60% of rows, no coin info) - counted, not stored.
            row = {"k": "x", **base, "src": sub, "p": progs}
            if truncated:
                row["tr"] = 1
            m["ev_x"] += 1
            self._write(row)

    def _write(self, row: dict) -> None:
        if not self.paused_disk:
            self.store.write(row)

    def _remember_pool(self, pool, bm, qm, cr, cc, how) -> None:
        if pool and pool not in self.pools:
            self.pools.add(pool)
            self.pool_pending.discard(pool)
            self.poolsf.write({"pool": pool, "bm": bm, "qm": qm, "cr": cr, "cc": cc, "via": how})

    # -- background tasks ---------------------------------------------------
    def _http(self, url: str, method: str, params: list) -> dict:
        req = urllib.request.Request(url, data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method,
                                                           "params": params}).encode(),
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, context=self.ctx, timeout=20) as r:
            return json.load(r)

    async def pool_resolver(self) -> None:
        """Look up base/quote mints for PumpSwap pools we haven't seen created."""
        while True:
            await asyncio.sleep(5)
            for _ in range(3):
                batch = list(self.pool_pending)[:100]
                if not batch:
                    break
                res = None
                for url in (PUBLIC_HTTP, helius_http()):
                    if not url:
                        continue
                    try:
                        res = await asyncio.to_thread(self._http, url, "getMultipleAccounts",
                                                      [batch, {"encoding": "base64", "commitment": "confirmed"}])
                        if "result" in res:
                            break
                    except Exception as e:
                        log.debug("pool lookup failed on %s: %s", url[:30], e)
                        res = None
                if not res or "result" not in res:
                    break
                for pool, acc in zip(batch, res["result"]["value"]):
                    if acc is None:
                        self.pool_pending.discard(pool)
                        self.pools.add(pool)
                        self.poolsf.write({"pool": pool, "missing": 1})
                        continue
                    try:
                        _n, f = self.amm.decode_account(base64.b64decode(acc["data"][0]))
                        self._remember_pool(pool, f.get("base_mint"), f.get("quote_mint"), f.get("creator"),
                                            f.get("coin_creator"), "lookup")
                    except Exception:
                        self.pool_pending.discard(pool)
                        self.minute["pool_decode_error"] += 1

    async def price_poller(self) -> None:
        url = "https://api.coinbase.com/v2/prices/SOL-USD/spot"
        while True:
            try:
                def get():
                    req = urllib.request.Request(url, headers={"User-Agent": "fomo-recorder"})
                    with urllib.request.urlopen(req, context=self.ctx, timeout=10) as r:
                        return float(json.load(r)["data"]["amount"])
                px = await asyncio.to_thread(get)
                self.last_price = px
                self.prices.write({"t": round(time.time(), 1), "sol_usd": px})
            except Exception as e:
                log.debug("price fetch failed: %s", e)
            await asyncio.sleep(60)

    async def ticker(self) -> None:
        last_stats = time.time()
        while True:
            await asyncio.sleep(1)
            self.store.flush()
            now = time.time()
            if now - last_stats >= 60:
                self._emit_stats(now - last_stats)
                last_stats = now

    def _emit_stats(self, secs: float) -> None:
        free = shutil.disk_usage(self.data).free
        was = self.paused_disk
        self.paused_disk = free < MIN_FREE_DISK_BYTES
        if self.paused_disk and not was:
            log.error("disk nearly full (%.1f GB free) - pausing event writes", free / 1e9)
            self.gaps.write({"from": round(time.time(), 3), "reason": "disk-full-pause"})
        if was and not self.paused_disk:
            self.gaps.write({"to": round(time.time(), 3), "reason": "disk-resume"})
        lat = sorted(self.lat)
        q = lambda p: round(lat[int(p * (len(lat) - 1))], 2) if lat else None
        m = self.minute
        self.total.update(m)
        st = {
            "t": round(time.time(), 1), "uptime_min": round((time.time() - self.started) / 60, 1),
            "endpoint": self.feed.current, "connected": self.feed.connected, "reconnects": self.feed.reconnects,
            "secs": round(secs, 1),
            "msgs_per_s": {s: round(m[f"msg_{s}"] / secs, 1) for s in SUBS},
            "failed_pct": {s: round(100 * m[f"failed_{s}"] / max(1, m[f"msg_{s}"])) for s in SUBS},
            "rows_per_min": {k[3:]: v for k, v in m.items() if k.startswith("ev_")},
            "mb_per_s": round(m["bytes"] / secs / 1e6, 3),
            "latency_s_p50_p90": [q(0.5), q(0.9)],
            "errors": {k: v for k, v in m.items() if "error" in k or k in ("partial_event", "unknown_event")},
            "pools_known": len(self.pools), "pools_pending": len(self.pool_pending),
            "sol_usd": self.last_price, "helius_ws_credits_month": round(self.usage.credits()),
            "disk_free_gb": round(free / 1e9, 1), "paused_disk": self.paused_disk,
            "rows_total": self.store.rows,
        }
        self.statsf.write(st)
        tmp = self.data / "status.json.tmp"
        tmp.write_text(json.dumps(st, indent=1))
        tmp.replace(self.data / "status.json")
        self.usage.save()
        self.minute = Counter()
        self.lat = []

    # -- lifecycle ----------------------------------------------------------
    async def run(self) -> None:
        self.gaps.write({"event": "recorder-start", "t": round(time.time(), 3)})
        loop = asyncio.get_running_loop()
        stop = asyncio.Event()
        for s in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(s, stop.set)
        tasks = [asyncio.create_task(c) for c in
                 (self.feed.run(), self.ticker(), self.pool_resolver(), self.price_poller())]
        stopper = asyncio.create_task(stop.wait())
        done, _ = await asyncio.wait([*tasks, stopper], return_when=asyncio.FIRST_COMPLETED)
        for t in tasks:
            t.cancel()
        for t in done:
            if t is not stopper and t.exception():
                log.error("task crashed", exc_info=t.exception())
        self.shutdown()

    def shutdown(self) -> None:
        self.store.close()
        self.usage.save()
        self.gaps.write({"event": "recorder-stop", "t": round(time.time(), 3),
                         "last_msg": round(self.feed.last_msg, 3)})
        log.info("stopped cleanly; %d rows this run", self.store.rows)


def main() -> None:
    import argparse
    ap = argparse.ArgumentParser(description="FOMO live recorder")
    ap.add_argument("--data", type=Path, default=DATA, help="data directory (default ./data)")
    ap.add_argument("--seconds", type=float, default=0, help="stop after N seconds (testing)")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    rec = Recorder(a.data)
    if a.seconds:
        async def timed():
            asyncio.get_running_loop().call_later(a.seconds, lambda: signal.raise_signal(signal.SIGTERM))
            await rec.run()
        asyncio.run(timed())
    else:
        asyncio.run(rec.run())


if __name__ == "__main__":
    main()
