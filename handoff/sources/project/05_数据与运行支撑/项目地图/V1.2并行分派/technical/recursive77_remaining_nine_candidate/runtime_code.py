"""Verify public runtime pins before the outer PRICE77 reader starts."""
import hashlib
import json
import os
from pathlib import Path
import stat

from inventory import PROJECT, need, raw_pin

NATIVE = PROJECT / "因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
SOURCES = (
    ("C_REAL价格265共享接入_v44/plan.json", "ea3e17a56eca4e0c56e9b79d8b2cba75ee2fa45068ec936f38a6bfdb796e247d", "public_pins"),
    ("C_有限窗口135共享上下文_v39/runtime_bindings.json", "f6fabd674556895d21a12fd37a8f760c9e77512310490839d667904ad8318fb0", "closure"),
    ("C_蜡烛61共享上下文_v41/runtime_additions.json", "e9f96ad5848ada8d8a08f3074943e5ed0d6fccdef44ae9c09348bf935e782185", None),
    ("B_递归77共享上下文_v28/bindings.json", "f2df7e111d0988fae65ee2dd2d8170f41ae71c5dc38d4f8a3ce5239a59c3a7e7", "public_code_pins"),
)
MACHO = {bytes.fromhex(x) for x in ("cffaedfe", "feedfacf", "cafebabe", "bebafeca", "cafebabf", "bfbafeca")}


def shape(st):
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)


def public_binaries():
    checked = {}
    for name, digest, key in SOURCES:
        _, raw = raw_pin(NATIVE / name, digest)
        rows = json.loads(raw)
        for row in rows if key is None else rows[key]:
            path = Path(row["path"])
            if path.suffix != ".dylib":
                continue
            need(path.resolve() == path and path.is_file(), "PRICE77_PUBLIC_NATIVE_LIBRARY_PATH_DRIFT")
            if path in checked:
                need(checked[path]["bytes"] == row["bytes"] and checked[path]["sha256"] == row["sha256"],
                     "PRICE77_CONFLICTING_PUBLIC_NATIVE_PIN")
                continue
            stat_before = path.stat()
            need(stat.S_ISREG(stat_before.st_mode) and stat_before.st_size == row["bytes"],
                 "PRICE77_PUBLIC_NATIVE_LIBRARY_SIZE_DRIFT")
            raw = path.read_bytes()
            need(raw[:4] in MACHO and hashlib.sha256(raw).hexdigest() == row["sha256"]
                 and shape(stat_before) == shape(path.stat()), "PRICE77_PUBLIC_NATIVE_LIBRARY_CONTENT_DRIFT")
            checked[path] = row | {"stat": shape(stat_before)}
    return checked


def exact_code_reader(base_gate, public, code_hits):
    """Only the original audited runtime gets its exact public binary closure."""
    def gate(event, args):
        if event in {"open", "ctypes.dlopen"} and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if path in public:
                need((event == "ctypes.dlopen" or not args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC))
                     and public[path]["stat"] == shape(path.stat()), "PRICE77_PUBLIC_NATIVE_WRITE_OR_REPLACEMENT")
                code_hits.add((event, str(path)))
                return
            if event == "ctypes.dlopen" and path.is_relative_to(PROJECT):
                raise ValueError("PRICE77_UNAPPROVED_PROJECT_NATIVE_LIBRARY")
        base_gate(event, args)
    return gate
