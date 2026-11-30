"""Addresses, paths and endpoints shared by every FOMO component."""
from __future__ import annotations

import os
import ssl
from dataclasses import dataclass
from pathlib import Path

import certifi

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
LOGS = ROOT / "logs"
IDL_DIR = Path(__file__).resolve().parent / "idl"

# --- on-chain programs / wallets -------------------------------------------
PUMP = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"          # pump.fun bonding curve
AMM = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"           # PumpSwap (graduated coins)
FOMO_RELAYER = "AgmLJBMDCqWynYnQiPCuj9ewsNNsBJXyzoUhD9LJzN51"  # pays fees for every fomo-app tx
PF_APP = "6Vo3245eszAb5wuqEMw8mGdbfRUdKbHhDHP5LcaGuTAB"        # wraps every pump.fun mobile-app swap

WSOL = "So11111111111111111111111111111111111111112"
USDC = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
NULL_KEY = "11111111111111111111111111111111"

# One logsSubscribe per address (the RPC only accepts one "mentions" key per sub).
SUBS = {"pump": PUMP, "amm": AMM, "fomo": FOMO_RELAYER, "pfapp": PF_APP}

# Programs that appear in almost every tx and say nothing about which app sent it.
BORING_PROGRAMS = {
    "ComputeBudget111111111111111111111111111111",
    "11111111111111111111111111111111",
    "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL",
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
    "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr",
    "Memo1UhkJRfHyvLMcVucJwxXeuD728EqVDDwQDxFMNo",
}


def load_env() -> dict[str, str]:
    env: dict[str, str] = {}
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    env.update({k: v for k, v in os.environ.items() if k in ("HELIUS_KEY",)})
    return env


def ssl_context() -> ssl.SSLContext:
    # python.org Python on macOS ships without system certs; use certifi's bundle.
    return ssl.create_default_context(cafile=certifi.where())


@dataclass(frozen=True)
class Endpoint:
    name: str
    ws: str
    http: str
    metered: bool  # True = costs Helius credits per MB streamed


def endpoints() -> list[Endpoint]:
    """Feed endpoints in priority order. Free public nodes first; Helius is a
    budget-capped backup because it bills 20 credits per MB of websocket data."""
    # (publicnode.com was tested 2026-11-29: accepts logsSubscribe but streams nothing.)
    eps = [
        Endpoint("solana-public", "wss://api.mainnet-beta.solana.com", "https://api.mainnet-beta.solana.com", False),
    ]
    key = load_env().get("HELIUS_KEY")
    if key:
        eps.append(Endpoint("helius", f"wss://mainnet.helius-rpc.com/?api-key={key}",
                            f"https://mainnet.helius-rpc.com/?api-key={key}", True))
    return eps


def helius_http() -> str | None:
    key = load_env().get("HELIUS_KEY")
    return f"https://mainnet.helius-rpc.com/?api-key={key}" if key else None


# Helius websocket backup budget per calendar month (credits). Free plan = 1M total;
# keep ~30% for ordinary RPC calls (pool lookups etc.).
HELIUS_WS_MONTHLY_CREDIT_BUDGET = 240_000  # free 1M minus ~600k spent on the 2b history download
HELIUS_CREDITS_PER_MB = 20
