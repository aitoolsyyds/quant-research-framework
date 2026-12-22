"""Bind only 195372/2012 A to the already supervised prefix witness."""
import argparse
from pathlib import Path
import sys
from types import FunctionType, SimpleNamespace
import json

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import sidecar as S

RUN = HERE / "run-001"
AUTHORITY = HERE / "REPLAY_AUTHORITY_V1.json"
SIDECAR_SHA = "fa9c3285dcb6f607256e4d8add4baa033738912fb4a6ee2e45a2285563cee3da"
SOURCES = {
    "ORIGINAL_WITNESS.json": "d13af6bf3c4abf4ed0c7ded964ae26ed78df1b90ae8a7d52aaf8e6aa046e9419",
    "WITNESS_WAIT.json": "17e0dd26d8fff669f0d514576a2b7976dafef992b00f5679829163166343b4c1",
    "WITNESS_CUSTODY.json": "eb0a370d391f3a5757bdb48fd0b7866cc64d2d96f4f964fee6f97ea52fd060e0",
    "SCOPE_READBACK.json": "d0bf3c7a44404dd5487353817b4d68ed66f194002daa016efddd285df74d84e9",
}
NATIVE = 195372
YEAR = "2012"


def bundle():
    S.need(S.pin(Path(S.__file__))["sha256"] == SIDECAR_SHA, "PINNED_V1_SIDECAR")
    sources = {name: S.pin(RUN / name) for name in SOURCES}
    S.need(all(ref["sha256"] == SOURCES[name] for name, ref in sources.items()), "ORIGINAL_61_BLOCK_CUSTODY_DRIFT")
    measured = S.load(sources["SCOPE_READBACK.json"])
    data = measured["scope"]
    catalog = frozenset((row["source_id"], c) for row in S.load(measured["component_catalog"])["sources"] for c in row["components"])
    scope = S.Scope(Path(data["owner"]), data["native"], data["year"], data["namespace"], data["profile"],
                    data["binding"], data["window"], catalog)
    plan = S.load(measured["native_resume_plan"])
    source = sources["ORIGINAL_WITNESS.json"]
    witnessed = S.load(source)
    S.need(scope.document() == data and (scope.native, scope.year, scope.namespace) == (NATIVE, YEAR, 1)
           and witnessed["ordered_commits"] == plan["old_commit_metadata"]
           and plan["old_offsets"] == list(range(248, 4, -4)) and plan["missing_offsets"] == [4, 0]
           and plan["missing_keys"] == 2528 and plan["frozen_observation_keys"] == 79000
           and len(witnessed["blocks"]) == 61 and sum(witnessed["original_prefix_states"].values()) == 76472,
           "EXACT_SINGLE_COLD_RESUME_WITNESS_GEOMETRY")
    contract = S.authority_document(scope, witnessed, source, sources["WITNESS_WAIT.json"], sources["WITNESS_CUSTODY.json"])
    return scope, contract, plan, measured


def current_authority(scope, contract):
    desired = S.ref_for(AUTHORITY, S._R.wire(contract))
    if AUTHORITY.is_file():
        S.need(S.pin(AUTHORITY) == desired and S.load(desired)["scope"] == scope.document(),
               "ORIGINAL_APPROVED_SCOPE_OR_EXACT_SIDECAR_CHANGED")
    return desired


def copy_function(fn, **changes):
    copy = FunctionType(fn.__code__, fn.__globals__ | changes, fn.__name__, fn.__defaults__, fn.__closure__)
    copy.__kwdefaults__ = fn.__kwdefaults__
    return copy


def wired_A(original_adapter, approved_ref, events, *, preview=False):
    scope, contract, plan, details = bundle()
    S.need(approved_ref == current_authority(scope, contract), "EXACT_CONTROLLER_BOUND_REPLAY_AUTHORITY_REQUIRED")
    assumed_out = Path(plan["old_output"])
    adapter_ref, = [r for r in plan["a_b_source"]["adapter_and_control"] if Path(r["path"]).name == "adapter.py"]
    S.need(S.pin(Path(original_adapter.__file__)) == adapter_ref and scope.owner == assumed_out / str(NATIVE),
           "EXACT_ORIGINAL_COMPUTE_ADAPTER_AND_OWNER")

    def basis(native):
        S.need(native == NATIVE, "ONLY_195372_2012_CAN_USE_THIS_ADAPTER")
        annual, entry, wire_book, base, req, spec, oracle, targets = original_adapter.basis(native)
        S.need(targets == {NATIVE: plan["frozen_days"]} and req["calendar"] == plan["calendar_metadata"]
               and req["input_complete"] == plan["input_complete"] and req["native_index"] == plan["native_index"]
               and req["target_sha256"] == scope.binding["schedule"] and req["input_manifest_sha256"] == scope.binding["input"]
               and req["production_profile"] == scope.profile and req["year"] == YEAR and req["mode"] == scope.binding["mode"]
               and req["chunk_days"] == 4 and req["component_catalog"] == details["component_catalog"]
               and req["parts"] == plan["prepared_parts_prohibited"], "ORIGINAL_195372_RUNTIME_INPUTS_DRIFT")
        private = copy_function(annual.run, Book=wire_book)
        replay = S.contextual_run(private, scope, approved_ref, events)
        return SimpleNamespace(Book=wire_book, run=replay), entry, wire_book, base, req, spec, oracle, targets

    if preview:
        basis(NATIVE)
    return SimpleNamespace(compute=copy_function(original_adapter.compute, basis=basis))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("mode", choices=("seal", "preview"))
    args = cli.parse_args()
    S.need(sys.flags.isolated and sys.flags.dont_write_bytecode, "EXACT_ISOLATED_ADAPTER_INVOCATION")
    scope, contract, plan, measured = bundle()
    pin = S.publish(AUTHORITY, contract) if args.mode == "seal" else current_authority(scope, contract)
    print(json.dumps({"status": "SEALED_195372_2012_REPLAY_AUTHORITY_ONLY", "authority": pin, "scope": measured["scope"],
                      "old_blocks": 61, "old_keys": 76472, "missing_offsets": plan["missing_offsets"],
                      "new_keys": 2528, "original_B_structure_keys": 79000, "original_B_fixed_samples": 0,
                      "production_started": False, "formal_credit": 0}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
