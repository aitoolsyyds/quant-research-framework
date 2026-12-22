"""Preserve production files while verifying real metadata and inherited native scope."""
from pathlib import Path
import json
import os
import sys
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import managed as M


def protect(event, args):
    if event.startswith("socket."):
        raise AssertionError("NO_EXTERNAL_NETWORK")
    if event == "open" and isinstance(args[0], str):
        need = M.need
        need(Path(args[0]).resolve() != M.P.LOCK, "NO_PRODUCTION_LOCK_OPEN")
        need(not args[2] & (os.O_CREAT | os.O_TRUNC | os.O_APPEND | os.O_RDWR | os.O_WRONLY), "READ_ONLY")
    if event == "subprocess.Popen":
        argv = args[1]
        permitted = ([sys.executable, "-I", "-B", str(M.HERE / "metadata.py")],
                     ["/usr/sbin/sysctl", "-n", "hw.memsize"], ["/usr/bin/memory_pressure", "-Q"],
                     ["lsof", "-nP", "-Fp", str(M.P.LOCK)], ["lsof", "-Fp", str(M.P.LOCK)])
        M.need(argv in permitted, "NO_UNSCOPED_PROCESS")


def main():
    sys.addaudithook(protect)
    state, ref = M.live_preflight()
    ns = M.runtime()
    owner = M.original_owner()
    needs = M.need
    needs(all(ns[key] == getattr(M, key) for key in ("CODE", "HOME", "RUN", "BOARD", "OUT", "STAGING", "ORDER",
                                                      "SCOPE", "PERIODS", "KEYS", "SAMPLES", "BASELINE", "ORDER_SCHEMA")),
          "NATIVE_SCOPE_INHERITANCE_DRIFT")
    with patch.object(M, "baseline_view", return_value=({"synthetic_wiring_only": True}, {}, {})):
        stage = M.stage_value(state, ref, {"same_inode": {"scope": "synthetic_wiring_only"}}, owner)
    needs(len(stage["prepared_manifest"]) == 709 and len(stage["calendar"]) == 2
          and sum(row["keys"] for row in stage["calendar"].values()) == 861516
          and all(len(row["keys_by_bucket"]) == 64 for row in stage["calendar"].values())
          and all(row["year"] == 2021 and row["frozen_sample_count"] == 2916 for row in stage["expected"].values()),
          "ORIGINAL_D111_STAGE_AND_2021_ORACLE_MATRIX_DRIFT")
    with patch.object(M, "real_terminal", return_value=({"scope": M.SCOPE}, {}, {})),             patch.object(M, "observed_release", return_value={"scope": "synthetic_terminal_wire_only"}):
        fake = M.collect(ns, False)
    needs(fake["wave29_scope"] == M.SCOPE and not any(key in fake for key in ("wave24_scope", "wave28_scope")),
          "LEGACY_NATIVE_WIRE_FIELD")
    print(json.dumps({"status": "WAVE29_REAL_2021_METADATA_AND_ISOLATED_STAGE_WIRING_PASSED", "frozen": ref,
        "private_terminal_uses": "wave29_scope", "prepared": len(stage["prepared_manifest"]),
        "native_cli": state["native_preflight"]["stdout"], "calendar": stage["calendar"],
        "requires_real_book_baseline": [132, 50920974], "source": "actual_EOY_frozen_scope",
        "production_lock_opened": False, "production_started": False, "formal_written": False}, ensure_ascii=False))


if __name__ == "__main__":
    main()
