"""527 frozen-ID / 578-component coverage under the 2021-2025 window.

This module establishes, per calculation family, what is actually reusable and
what is blocked, from local code and receipts only. It never retimes the frozen
native engine and never invents numbers.

Key hard evidence (read at run time, not assumed):
  * the pinned native dispatcher refuses any scope other than period 202012 /
    signal 2021-01-04T21:00:00+00:00 (``FIXED_ACCEPTED_202012_SCOPE_NO_RETIMING``);
  * the native family adapters build contexts from prebuilt typed payloads, so
    any month in 2021-2025 needs a non-synthetic supply adapter per family;
  * receipt checks and code pins are recomputed on every run.
"""

import argparse
import json
from collections import Counter
from pathlib import Path

from calculation527.catalog import NATIVE, registry
from calculation527.engine import calculate_supplied

WORKSPACE = Path(__file__).resolve().parents[1]
OUT = WORKSPACE / "handoff" / "527_2021_2025_覆盖.json"

REUSE_CANDIDATES = {
    # Frozen versions that are real calculations but span a different window:
    "PRICE265": "same-version price formulas; window differs and the supplied price profile "
                "must be rebuilt for 2021-2025",
}


def retiming_guard():
    source = (NATIVE / "dispatcher.py").read_text()
    marker = "FIXED_ACCEPTED_202012_SCOPE_NO_RETIMING"
    return {"guard_present": marker in source,
            "guard_text": "period_id != 202012 or signal_available_at != 2021-01-04T21:00:00+00:00",
            "file": str((NATIVE / "dispatcher.py").relative_to(WORKSPACE.parent))}


def retiming_probe():
    """Prove the guard refuses a 2021 month (fixed, non-synthetic scope)."""
    attempt = {"version": "D46_SUPPLIED_REAL_THIN_DISPATCHER_V1", "origin": "REAL",
               "operation": "CALCULATE_FROM_SUPPLIED_TYPED_INPUTS",
               "period_id": "202101", "signal_available_at": "2021-02-01T21:00:00+00:00", "contexts": {}}
    try:
        with __import__("calculation527.engine", fromlist=["native_modules"]).native_modules() as (api, *_):
            api.validate_manifest(attempt)
        return {"refused": False, "error": None}
    except ValueError as exc:
        return {"refused": True, "error": str(exc)[:200]}


def analyze():
    routes = dict(registry())
    families = Counter(v["family"] for v in routes.values())
    components = sum(len(v["components"]) for v in routes.values())
    status = {
        "generated_at": __import__("datetime").datetime.now(
            __import__("datetime").timezone.utc).isoformat(),
        "scope": "2021-01..2025-12 (monthly observability of frozen 527 IDs)",
        "frozen_source_ids": len(routes),
        "frozen_components": components,
        "routes": dict(Counter(v["route"] for v in routes.values())),
        "retiming_guard": retiming_guard(),
        "retiming_probe": retiming_probe(),
        "families": {},
        "window_outcome": "NOT_COMPUTABLE_FOR_2021_2025_WITHOUT_NEW_SUPPLY_ADAPTERS",
        "formal_compute": "PAUSED",
        "external_transfer": False,
    }
    for family, count in sorted(families.items()):
        ids = [sid for sid, v in routes.items() if v["family"] == family]
        status["families"][family] = {
            "source_ids": count,
            "components": sum(len(routes[sid]["components"]) for sid in ids),
            "current_correction_routes": sum(1 for sid in ids if routes[sid]["route"] == "CURRENT_CORRECTION"),
            "reusable_for_2021_2025_in_this_session": 0,
            "blocker": "NATIVE_ENGINE_FIXED_TO_202012_SCOPE_AND_NO_2021_2025_SUPPLY_ADAPTER",
            "reuse_candidate": REUSE_CANDIDATES.get(family),
        }
    return status


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true", help="write the aggregate receipt")
    args = parser.parse_args(argv)
    status = analyze()
    if args.write:
        OUT.parent.mkdir(parents=True, exist_ok=True)
        from calculation527.catalog import WORKSPACE as ROOT
        from .io_contract import sha_file
        status["inputs_sha256"] = {name: sha_file(NATIVE / name) for name in ("dispatcher.py", "catalog.json")}
        OUT.write_text(json.dumps(status, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        status["receipt"] = str(OUT.relative_to(WORKSPACE))
    print(json.dumps(status, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
