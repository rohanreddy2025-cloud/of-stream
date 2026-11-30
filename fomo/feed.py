"""Live Solana log feed with failover, stall detection and gap tracking.

One websocket, one logsSubscribe per watched address. If the connection dies or goes
quiet, we reconnect (free public node first, Helius as a budget-capped backup) and
record the exact gap so later analysis can exclude it.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from pathlib import Path
from typing import Callable

from websockets.asyncio.client import connect

from .config import HELIUS_CREDITS_PER_MB, HELIUS_WS_MONTHLY_CREDIT_BUDGET, Endpoint, ssl_context

log = logging.getLogger("feed")

# handler(sub_name, value, slot, recv_time_seconds, n_bytes)
Handler = Callable[[str, dict, int, float, int], None]


class HeliusUsage:
    """Tracks websocket bytes streamed from Helius this calendar month."""

    def __init__(self, path: Path):
        self.path = path
        self.month = time.strftime("%Y-%m", time.gmtime())
        self.bytes = 0
        if path.exists():
            try:
                d = json.loads(path.read_text())
                if d.get("month") == self.month:
                    self.bytes = int(d.get("bytes", 0))
            except Exception:
                pass

    def _roll(self) -> None:
        m = time.strftime("%Y-%m", time.gmtime())
        if m != self.month:
            self.month, self.bytes = m, 0

    def add(self, n: int) -> None:
        self._roll()
        self.bytes += n

    def credits(self) -> float:
        return self.bytes / 1e6 * HELIUS_CREDITS_PER_MB

    def exhausted(self) -> bool:
        self._roll()
        return self.credits() >= HELIUS_WS_MONTHLY_CREDIT_BUDGET

    def save(self) -> None:
        self.path.write_text(json.dumps({"month": self.month, "bytes": self.bytes}))


class _ReturnToPrimary(Exception):
    pass


class _Stalled(Exception):
    pass


class Feed:
    STALL_SECS = 20            # whole connection silent this long -> dead (normal: ~600 msgs/s)
    SUB_STALL_SECS = 180       # one subscription silent this long while others flow -> reconnect
    BACKUP_MAX_SECS = 120      # on a paid backup, retry the free primary after 2 min (15 min cost ~23k credits)
    HEALTHY_SECS = 120

    def __init__(self, endpoints: list[Endpoint], subs: dict[str, str], handler: Handler,
                 usage: HeliusUsage, on_gap: Callable[[dict], None]):
        self.endpoints = endpoints
        self.subs = subs
        self.handler = handler
        self.usage = usage
        self.on_gap = on_gap
        self.ctx = ssl_context()
        self.current: str | None = None
        self.connected = False
        self.reconnects = 0
        self.last_msg = time.time()
        self.gap_open: dict | None = None

    async def run(self) -> None:
        idx, fails = 0, 0
        while True:
            ep = self.endpoints[idx]
            if ep.metered and self.usage.exhausted():
                log.warning("Helius websocket budget used up; staying on free endpoints")
                idx = 0
                await asyncio.sleep(30)
                continue
            started = time.time()
            reason = "?"
            try:
                await self._session(ep, primary=(idx == 0))
            except asyncio.CancelledError:
                raise
            except _ReturnToPrimary:
                reason = "return-to-primary"
            except Exception as e:  # network errors, stalls, server closes
                reason = f"{type(e).__name__}: {e}"[:200]
            self.connected = False
            self._open_gap(ep.name, reason)
            self.reconnects += 1
            healthy = time.time() - started > self.HEALTHY_SECS
            log.warning("disconnected from %s after %.0fs: %s", ep.name, time.time() - started, reason)
            if reason == "return-to-primary" or healthy:
                idx, fails = 0, 0
                await asyncio.sleep(0.5)
            else:
                fails += 1
                idx = (idx + 1) % len(self.endpoints)
                await asyncio.sleep(1 if idx != 0 else min(30, 2 ** min(fails, 5)))

    def _open_gap(self, endpoint: str, reason: str) -> None:
        if self.gap_open is None:
            self.gap_open = {"from": round(self.last_msg, 3), "endpoint": endpoint, "reason": reason}

    def _close_gap(self, now: float, endpoint: str) -> None:
        if self.gap_open is not None:
            g = self.gap_open
            g.update({"to": round(now, 3), "secs": round(now - g["from"], 3), "resumed_on": endpoint})
            self.on_gap(g)
            self.gap_open = None

    async def _session(self, ep: Endpoint, primary: bool) -> None:
        log.info("connecting to %s", ep.name)
        async with connect(ep.ws, ssl=self.ctx, max_size=2 ** 24, max_queue=4096,
                           ping_interval=20, ping_timeout=30, open_timeout=15, close_timeout=3) as ws:
            pending: dict[int, str] = {}
            for i, (name, addr) in enumerate(self.subs.items(), start=1):
                pending[i] = name
                await ws.send(json.dumps({"jsonrpc": "2.0", "id": i, "method": "logsSubscribe",
                                          "params": [{"mentions": [addr]}, {"commitment": "confirmed"}]}))
            idmap: dict[int, str] = {}
            started = time.time()
            last_by_sub = {n: started for n in self.subs}
            next_check = started + 10
            self.current = ep.name
            while True:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=self.STALL_SECS)
                except asyncio.TimeoutError:
                    raise _Stalled(f"no data for {self.STALL_SECS}s")
                now = time.time()
                if ep.metered:
                    self.usage.add(len(raw))
                msg = json.loads(raw)
                if "id" in msg:
                    if "error" in msg:
                        raise RuntimeError(f"subscribe failed: {msg['error']}")
                    idmap[msg["result"]] = pending.pop(msg["id"], "?")
                    if not pending:
                        self.connected = True
                        log.info("subscribed on %s (%d subs)", ep.name, len(idmap))
                    continue
                params = msg.get("params")
                if not params:
                    continue
                sub = idmap.get(params.get("subscription"))
                if sub is None:
                    continue
                self._close_gap(now, ep.name)
                self.last_msg = now
                last_by_sub[sub] = now
                res = params["result"]
                self.handler(sub, res["value"], res["context"]["slot"], now, len(raw))
                if now >= next_check:
                    next_check = now + 10
                    quiet = [n for n, t in last_by_sub.items() if now - t > self.SUB_STALL_SECS]
                    if quiet:
                        raise _Stalled(f"subscriptions silent: {quiet}")
                    if not primary and now - started > self.BACKUP_MAX_SECS:
                        raise _ReturnToPrimary()
