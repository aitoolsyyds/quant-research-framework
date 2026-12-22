"""Bind only 195180/2013 A to the already supervised prefix witness."""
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
    "ORIGINAL_WITNESS.json": "499553e6cf5fd86c3be3a4e541a76410e5473213ec70b9edca19136a95b3e995",
    "WITNESS_WAIT.json": "ca17cdb33f83cc1b576c39200d944bec9111bbcf50bcadebf1827218766c60a8",
    "WITNESS_CUSTODY.json": "678b7dfc5400244db7b7459da93014d84d4f91817ababa6ed51486fc633ed3e3",
    "SCOPE_READBACK.json": "caa3c0103fe3bffa1da7f22b3e2f124192aea698ab7a47e8cb0fcc72a519d418",
}
NATIVE = 195180
YEAR = "2013"


def bundle():
    S.need(S.pin(Path(S.__file__))["sha256"] == SIDECAR_SHA, "PINNED_V1_SIDECAR")
    sources = {name: S.pin(RUN / name) for name in SOURCES}
    S.need(all(ref["sha256"] == SOURCES[name] for name, ref in sources.items()), "ORIGINAL_59_BLOCK_CUSTODY_DRIFT")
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
           and plan["old_offsets"] == list(range(248, 12, -4)) and plan["missing_offsets"] == [12, 8, 4, 0]
           and plan["missing_keys"] == 5056 and plan["frozen_observation_keys"] == 79632
           and len(witnessed["blocks"]) == 59 and sum(witnessed["original_prefix_states"].values()) == 74576,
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
        S.need(native == NATIVE, "ONLY_195180_2013_CAN_USE_THIS_ADAPTER")
        annual, entry, wire_book, base, req, spec, oracle, targets = original_adapter.basis(native)
        S.need(targets == {NATIVE: plan["frozen_days"]} and req["calendar"] == plan["calendar_metadata"]
               and req["input_complete"] == plan["input_complete"] and req["native_index"] == plan["native_index"]
               and req["target_sha256"] == scope.binding["schedule"] and req["input_manifest_sha256"] == scope.binding["input"]
               and req["production_profile"] == scope.profile and req["year"] == YEAR and req["mode"] == scope.binding["mode"]
               and req["chunk_days"] == 4 and req["component_catalog"] == details["component_catalog"]
               and req["parts"] == plan["prepared_parts_prohibited"], "ORIGINAL_195180_RUNTIME_INPUTS_DRIFT")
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
    print(json.dumps({"status": "SEALED_195180_2013_REPLAY_AUTHORITY_ONLY", "authority": pin, "scope": measured["scope"],
                      "old_blocks": 59, "old_keys": 74576, "missing_offsets": plan["missing_offsets"],
                      "new_keys": 5056, "original_B_structure_keys": 79632, "original_B_fixed_samples": 0,
                      "production_started": False, "formal_credit": 0}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
