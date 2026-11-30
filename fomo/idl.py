"""Generic Anchor-IDL / Borsh decoder.

Driven entirely by pump.fun's official IDL files (fomo/idl/*.json), so when pump.fun
appends fields to an event we keep decoding: fields are read in order and decoding
stops cleanly if the data ends early (older event version) or has extra bytes (newer).
"""
from __future__ import annotations

import json
import struct
from pathlib import Path
from typing import Any

import base58

_PRIM = {
    "u8": ("<B", 1), "i8": ("<b", 1), "u16": ("<H", 2), "i16": ("<h", 2),
    "u32": ("<I", 4), "i32": ("<i", 4), "u64": ("<Q", 8), "i64": ("<q", 8),
    "f32": ("<f", 4), "f64": ("<d", 8),
}


class Short(Exception):
    """Data ended before the field did."""


class IDL:
    def __init__(self, path: str | Path):
        d = json.loads(Path(path).read_text())
        self.address: str = d["address"]
        self.types: dict[str, dict] = {t["name"]: t["type"] for t in d.get("types", [])}
        self.events: dict[bytes, str] = {bytes(e["discriminator"]): e["name"] for e in d.get("events", [])}
        self.accounts: dict[bytes, str] = {bytes(a["discriminator"]): a["name"] for a in d.get("accounts", [])}

    # -- public ---------------------------------------------------------------
    def decode_event(self, data: bytes) -> tuple[str | None, dict[str, Any] | None, bool]:
        """Returns (event_name, fields, complete). (None, None, False) if unknown."""
        name = self.events.get(data[:8])
        if name is None:
            return None, None, False
        fields, complete = self._struct(self.types[name], data, 8, partial=True)[0:2]
        return name, fields, complete

    def decode_account(self, data: bytes) -> tuple[str | None, dict[str, Any] | None]:
        name = self.accounts.get(data[:8])
        if name is None:
            return None, None
        fields, _complete, _ = self._struct(self.types[name], data, 8, partial=True)
        return name, fields

    # -- internals ------------------------------------------------------------
    def _struct(self, td: dict, buf: bytes, off: int, partial: bool = False):
        out: dict[str, Any] = {}
        fields = td.get("fields", [])
        for i, f in enumerate(fields):
            name, ty = (f["name"], f["type"]) if isinstance(f, dict) else (str(i), f)
            try:
                out[name], off = self._read(ty, buf, off)
            except (Short, struct.error, IndexError):
                if partial:
                    return out, False, off
                raise Short(name)
        return out, True, off

    def _read(self, ty: Any, buf: bytes, off: int) -> tuple[Any, int]:
        if isinstance(ty, str):
            if ty in _PRIM:
                fmt, n = _PRIM[ty]
                if off + n > len(buf):
                    raise Short(ty)
                return struct.unpack_from(fmt, buf, off)[0], off + n
            if ty == "bool":
                if off >= len(buf):
                    raise Short(ty)
                return buf[off] != 0, off + 1
            if ty in ("u128", "i128"):
                if off + 16 > len(buf):
                    raise Short(ty)
                return int.from_bytes(buf[off:off + 16], "little", signed=(ty == "i128")), off + 16
            if ty == "pubkey":
                if off + 32 > len(buf):
                    raise Short(ty)
                return base58.b58encode(buf[off:off + 32]).decode(), off + 32
            if ty in ("string", "bytes"):
                (ln,) = struct.unpack_from("<I", buf, off)
                end = off + 4 + ln
                if end > len(buf):
                    raise Short(ty)
                raw = buf[off + 4:end]
                return (raw.decode("utf-8", "replace") if ty == "string" else raw.hex()), end
            raise ValueError(f"unsupported type {ty}")
        if "vec" in ty:
            (ln,) = struct.unpack_from("<I", buf, off)
            off += 4
            items = []
            for _ in range(ln):
                v, off = self._read(ty["vec"], buf, off)
                items.append(v)
            return items, off
        if "option" in ty:
            if off >= len(buf):
                raise Short("option")
            if buf[off] == 0:
                return None, off + 1
            return self._read(ty["option"], buf, off + 1)
        if "array" in ty:
            inner, n = ty["array"]
            if inner == "u8":
                if off + n > len(buf):
                    raise Short("array")
                return buf[off:off + n].hex(), off + n
            items = []
            for _ in range(n):
                v, off = self._read(inner, buf, off)
                items.append(v)
            return items, off
        if "defined" in ty:
            d = ty["defined"]
            name = d["name"] if isinstance(d, dict) else d
            td = self.types[name]
            if td["kind"] == "struct":
                v, _complete, off = self._struct(td, buf, off)
                return v, off
            if td["kind"] == "enum":
                if off >= len(buf):
                    raise Short("enum")
                variant = td["variants"][buf[off]]
                off += 1
                if variant.get("fields"):
                    v, _c, off = self._struct({"fields": variant["fields"]}, buf, off)
                    return {variant["name"]: v}, off
                return variant["name"], off
        raise ValueError(f"unsupported type {ty}")
