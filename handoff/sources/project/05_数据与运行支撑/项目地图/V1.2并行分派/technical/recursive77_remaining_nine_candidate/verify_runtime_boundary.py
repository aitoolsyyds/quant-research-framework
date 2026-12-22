"""Trace actual PRICE265 initializer with the original and exact-library reader."""
import json
import os
from pathlib import Path
import sys

import inventory as inv
import managed
from runtime_code import NATIVE, exact_code_reader, public_binaries

B56 = NATIVE / "B_PRICE265真实拼接修复_v56/price_native.py"
B56_PIN = "459da412aba75d1f52b9f3ee832e27b0e21cb51242d695e43850fdcc25296476"
ATTEMPT = Path(__file__).resolve().parent / "never_created_runtime_probe"
LOCK = inv.LOCK


def trace(mode):
    runner = managed.runtime("batch-01")
    libraries = public_binaries()
    b56 = managed.module_at(B56, "_price77_public_runtime_probe", B56_PIN)
    prepared_hits, seen, rejected, opened = set(), set(), [], []
    guard = runner.authorized_reader({"d74": {"prepared_parts": []}}, ATTEMPT, ATTEMPT, prepared_hits)
    wrapped = exact_code_reader(guard, libraries, seen) if mode == "exact" else guard

    def trace_gate(event, args):
        if event in ("fcntl.flock", "fcntl.lockf"):
            raise AssertionError("PROBE_CANNOT_ACCESS_ANY_LEASE")
        try:
            wrapped(event, args)
        except ValueError as exc:
            if event == "open":
                rejected.append({"path": str(Path(os.fsdecode(args[0])).resolve()), "reason": str(exc)})
            raise
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if path.is_relative_to(inv.PROJECT):
                opened.append(str(path))
    sys.addaudithook(trace_gate)

    # Deliberately exercise the real initializer, never calculate a factor.
    try:
        object_ = b56.NativeAPI(b56.REAL)
        total = len(object_.engine.sources)
    except ValueError:
        if mode != "original" or not rejected:
            raise
        total = 0
    if mode == "original":
        assert total == 0
        assert rejected[-1]["path"].endswith("A_共享价格计算组_v2/source_reference.dylib")
    else:
        assert total == 265 and seen
        denied = [
            ("open", (str(NATIVE / "unbound-other.dylib"), "rb", os.O_RDONLY)),
            ("open", (str(NATIVE / "unbound-original.parquet"), "rb", os.O_RDONLY)),
            ("open", (str(LOCK), "rb", os.O_RDONLY)),
            ("ctypes.dlopen", (str(NATIVE / "unbound-other.dylib"),)),
            ("open", (str(next(iter(libraries))), "wb", os.O_WRONLY)),
        ]
        for event, args in denied:
            try:
                wrapped(event, args)
            except ValueError:
                continue
            raise AssertionError((event, args))
    assert not prepared_hits and str(LOCK) not in opened
    assert all(Path(path).suffix in {".json", ".py", ".pyc", ".dylib"} for path in opened)
    return {"mode": mode, "initializer_sources": total, "first_denied": rejected[:1], "prepared_input_reads": 0,
            "project_data_body_reads": 0, "original_public_library_pins": list(libraries.values()),
            "accepted_exact_code_access": sorted(seen), "unbound_open_load_and_write_denials": mode == "exact"}


if __name__ == "__main__":
    print(json.dumps(trace(sys.argv[1]), ensure_ascii=False, indent=2))
