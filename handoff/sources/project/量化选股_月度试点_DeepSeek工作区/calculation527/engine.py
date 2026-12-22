"""Current raw-factor routing. Source inputs are supplied by the owning local project."""

from contextlib import contextmanager
import importlib
import sys

from .catalog import CORRECTIONS, NATIVE, registry
from .overrides import compute


@contextmanager
def native_modules():
    """The owning frozen package uses local top-level module names."""
    previous = sys.path[:]
    sys.path[:0] = [str(CORRECTIONS), str(NATIVE)]
    try:
        names = {"dispatcher": NATIVE, "family_adapters": NATIVE, "support": NATIVE, "current": CORRECTIONS}
        modules = tuple(importlib.import_module(name) for name in names)
        for (name, folder), module in zip(names.items(), modules, strict=True):
            if module.__file__ != str(folder / f"{name}.py"):
                raise ImportError(f"wrong native module for {name}")
        yield modules
    finally:
        sys.path[:] = previous


def calculate_supplied(source_ids, factory, manifest):
    """Calculate explicit raw output keys from approved, prebuilt typed inputs.

    Contexts use the native local engine's exact period and input contracts. No
    history/production job or provider is started by this entry point.
    """
    source_ids = list(source_ids)
    routes = dict(registry())
    if not source_ids or len(set(source_ids)) != len(source_ids) or set(source_ids) - routes.keys():
        raise ValueError("request must contain distinct frozen source IDs")
    with native_modules() as (api, adapters, support, current):
        api.validate_manifest(manifest)
        requests = [api.request(sid, manifest) for sid in source_ids]
        old = [r for r in requests if routes[r["source_id"]]["route"] == "EXISTING_NATIVE"]
        revised = [r for r in requests if routes[r["source_id"]]["route"] == "CURRENT_CORRECTION"]
        rows, receipt = api.calculate_real(old, factory, manifest) if old else ([], None)
        corrected, corrected_receipt = [], []
        with support.isolated():
            supplied = {}
            for request in revised:
                sid = request["source_id"]
                route = routes[sid]
                family = route["family"]
                header = manifest["contexts"][family]
                record = {**support.catalog()["records"][sid], "effective_project_version": route["current_version"]}
                api.validate_context(request, record, header, manifest)
                if (support.canonical(factory.describe(family)) != support.canonical(header)
                        or factory.fingerprint(family) != header["input_logical_hash"]):
                    raise ValueError("incorrect correction context header or input hash")
                if family not in supplied:
                    objects = factory.prepare(family)
                    if (objects.get("_d46_input_origin") != manifest["origin"]
                            or factory.prepared_fingerprint(family, objects) != header["prepared_context_hash"]):
                        raise ValueError("incorrect correction prepared context origin or hash")
                    supplied[family] = objects
                updated = {**request, "project_version": route["current_version"]}
                expected = api.rows_expected(updated)
                seen = set()
                try:
                    native = list(compute(current, sid, updated, supplied[family], manifest))
                except (ValueError, ArithmeticError, KeyError) as exc:
                    corrected.extend(api.rejected(updated, record, manifest, header,
                                                  f"CORRECTED_CALCULATE:{type(exc).__name__}:{exc}", "HELD"))
                    corrected_receipt.append({"source_id": sid, "state": "HELD_COMPONENT_ERROR", "reason": str(exc)})
                    continue
                for output in native:
                    if family == "PRICE265":
                        output = {**output, "source_id": sid, "source_version": updated["source_version"],
                                  "origin": "ARTIFICIAL" if manifest["origin"] == "ARTIFICIAL_SYNTHETIC" else "REAL"}
                    component = output.get("component_id", updated["components"][0])
                    item = api.normalize(updated, record, output, manifest, header, component)
                    key = (item["security_id"], component)
                    if key not in expected or key in seen:
                        raise ValueError("invalid corrected component identity")
                    seen.add(key)
                    corrected.append(item)
                if seen != expected:
                    raise ValueError("corrected computation did not emit all requested output keys")
                corrected_receipt.append({"source_id": sid, "state": "CALLED_CURRENT", "keys": len(seen)})
            for family in supplied:
                if factory.fingerprint(family) != manifest["contexts"][family]["input_logical_hash"]:
                    raise ValueError("corrected supplied inputs mutated")
        rows += corrected
        for r in rows:
            if r["project_version"] != routes[r["source_id"]]["current_version"]:
                raise ValueError("output version differs from the authoritative definition")
        return rows, {"unchanged": receipt, "current_corrections": corrected_receipt,
                      "source_count": len(source_ids), "output_keys": len(rows),
                      "production_scheduled": False}
