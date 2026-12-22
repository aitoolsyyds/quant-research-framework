"""Bounded synthetic fixtures exercising real arithmetic implementations."""

from collections import Counter
from datetime import date
from pathlib import Path
import sys

from .catalog import DEFINITIONS, NATIVE, registry
from .engine import calculate_supplied, native_modules


def public_price(public):
    # The fixture gives the long-seed indicator an explicit artificial start
    # and uses a compact calendar. Historical production windows are separate.
    original = public.weekdays
    def sessions(start, end):
        return [date(1997, 12, 31), *original(start, end)]
    public.weekdays = sessions
    try:
        return public.price_fixture()
    finally:
        public.weekdays = original


def public_fiscal(public, support):
    sys.path.insert(0, str(DEFINITIONS / "OSAP"))
    try:
        from check_fiscal_definitions import fiscal_fixture
    finally:
        sys.path.pop(0)
    bridge = support.module("_calculation527_synthetic_fiscal", support.BASE / "B_REAL财报162共享接入_v36/bridge.py")
    security, get_context, meta, _, selected = fiscal_fixture(bridge, first_year=2011)
    skeleton = get_context()
    sessions = [(d, public.close(d).isoformat()) for d in public.weekdays(date(2010, 1, 1), date(2024, 6, 30))]
    # Select only filings already available at the artificial scoring cutoff.
    selected = [row for row in selected if row["assumed_available_at"] <= public.SIGNAL]
    payload = {"data_origin": public.T, "raw": skeleton.catalog, "selected": selected,
               "fields": list(skeleton.fields), "sessions": sessions, "meta": meta}
    def build(p):
        return {"module": bridge, "contexts": {security: bridge.SelectedFiscalContext(
            security, p["raw"], p["selected"], p["fields"], p["sessions"], "ARTIFICIAL")},
                "meta": p["meta"], "_d46_prepared_payload": p}
    return [security], payload, build, []


def selfcheck(families=None):
    routes = dict(registry())
    with native_modules() as (api, adapters, support, _):
        import public_smoke
        families = list(families) if families else list(public_smoke.BUILDERS)
        if len(set(families)) != len(families) or set(families) - public_smoke.BUILDERS.keys():
            raise ValueError("unknown or repeated synthetic family")
        results = {}
        for family in families:
            if family == "PRICE265":
                ids, payload, builder, _ = public_price(public_smoke)
            elif family == "FISCAL162":
                ids, payload, builder, _ = public_fiscal(public_smoke, support)
            else:
                ids, payload, builder, _ = public_smoke.BUILDERS[family]()
            header = api.header(family, ids, input_hash=support.digest(payload),
                                reference_manifest="SYNTHETIC_BOUNDED_" + family)
            manifest = api.scope({family: header})
            factory = adapters.InMemoryContextFactory({family: header}, {family: builder}, {family: payload})
            sources = [sid for sid, row in routes.items() if row["family"] == family]
            rows, receipt = calculate_supplied(sources, factory, manifest)
            keys = {(row["source_id"], row["security_id"], row["component_id"]) for row in rows}
            expected = {(sid, security, component) for sid in sources for security in ids
                        for component in routes[sid]["components"]}
            if keys != expected or len(rows) != len(expected) or not all(row["synthetic"] for row in rows):
                raise ValueError(f"raw key coverage or synthetic origin mismatch: {family}")
            checks = receipt["current_corrections"] + (receipt["unchanged"] or {}).get("preflight", [])
            errors = [{"source_id": r["source_id"], "reason": r.get("error", r.get("reason"))}
                      for r in checks if r["state"] == "HELD_COMPONENT_ERROR"]
            source_states = {sid: Counter() for sid in sources}
            reasons = Counter()
            for row in rows:
                source_states[row["source_id"]][row["state"]] += 1
                if row["state"] in ("HELD", "REJECTED"):
                    reasons.update(row["reason_codes"])
            results[family] = {
                "requested_sources": len(sources), "expected_and_emitted_keys": len(rows),
                "nonfinite_only_source_ids": [sid for sid, states in source_states.items() if not states["FINITE"]],
                "states": dict(Counter(row["state"] for row in rows)), "component_errors": errors,
                "held_or_rejected_reasons": dict(reasons),
                "current_routes_called": sum(v["state"] == "CALLED_CURRENT" for v in receipt["current_corrections"]),
                "old_routes_called": (receipt["unchanged"] or {}).get("component_calls", 0),
                "semantic_sha256": support.digest(rows),
            }
            yield family, results[family]
