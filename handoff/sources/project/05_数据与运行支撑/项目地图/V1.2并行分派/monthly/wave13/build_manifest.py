"""Seal the candidate's reviewed code and the original 33/2012 control references."""
from pathlib import Path
import shutil

from acceptance import HERE, bound, doc, ref, require, seal

W12_VERSION = "88b3fffb38ec7f4b83abd4aff659d915a9bb4dd8b8cefe12f31f9176484976a5"
CONTROL = "5f0dffa25c68e2d622e6a34421b0eb7a4cad213bb0ee98f184e760e012faf488"
MONTH = "f3f5256e61c7d4c1de18156043ba2b459cf217371ec8b789a11df9ae13074b0f"


def main():
    prior = HERE.parent / "wave12"
    control_file = prior / "REAL_CONTROL_IDENTITIES_READBACK_2.json"
    previous_version = prior / "VERSION_CATALOG.json"
    require(ref(previous_version)["sha256"] == W12_VERSION and ref(control_file)["sha256"] == CONTROL,
            "Previously validated source manifest changed")
    history = doc(previous_version)
    month = doc(control_file)["monthly"]
    require(month["scope"] == "month61.33.2012" and month["runtime_task_identity"] == MONTH,
            "Exact monthly control identity changed")
    for pin in (month["registered_isolated_node"], month["previous_release"], *month["code_pin_chain"]):
        bound(pin)
    node = doc(Path(month["registered_isolated_node"]["path"]))
    require(node["identity"] == MONTH and node["isolated_binding"]["year_readset"] == month["year_readset"],
            "Exact yearly readset reference changed")
    old, dual = (history[m] for m in ("legacy-serial", "inherited-pair"))
    for version in (old, dual):
        for item in (*version["modules"].values(), version["monthly_phase_supervisor"]):
            bound(item)
    for item in history["fixture"].values():
        bound(item)

    package = HERE / "candidate"
    core = package / "scheduler_v2"
    core.mkdir(exist_ok=True)
    for name, item in dual["modules"].items():
        copied = core / name
        if not copied.exists():
            shutil.copyfile(item["path"], copied)
        require(ref(copied)["sha256"] == item["sha256"], "Candidate core packaging drift")
    new = ref(package / "tech265_capacity_native_run_v1/run_once.py")
    require(new["sha256"] != old["monthly_phase_supervisor"]["sha256"], "Expected additive supervisor change")
    new_core = {name: ref(core / name) for name in dual["modules"]}
    variants = {
        "legacy-serial": old,
        "candidate-serial-old-core": old | {"monthly_phase_supervisor": new},
        "candidate-serial-new-core": dual | {"modules": new_core, "monthly_phase_supervisor": new,
                                           "handoff": "legacy"},
        "inherited-pair": dual | {"modules": new_core, "monthly_phase_supervisor": new},
    }
    patch = ref(HERE / "CANDIDATE.patch")
    lease_evidence = HERE.parent / "wave11" / "NATIVE_MODERATOR_RERUN.json"
    seal(HERE / "RELEASE.json", {
        "kind": "MONTH13_UNDEPLOYED_RELEASE_CANDIDATE",
        "release": "month61-native-standalone-lease-v1",
        "parent_catalog": ref(previous_version),
        "original_control": ref(control_file),
        "exact_monthly_scope": month,
        "year_readset_body_opened": False,
        "native_state_present_at_current_readback": (Path(node["task"]["cwd"]) / "native_state").exists(),
        "upstream_scheduler_lease_patch": ref(HERE.parent / "wave11" / "CANDIDATE.patch"),
        "upstream_scheduler_lease_crash_evidence": ref(lease_evidence),
        "supervisor_delta": patch,
        "fixture": history["fixture"],
        **variants,
        "admission": {
            "installation_status": "CANDIDATE_NOT_DEPLOYED",
            "whole_bundle_required_for_dual_mode": True,
            "operator_owns_true_shared_lock_and_passes_same_open_description": True,
            "private_lease_remains_separate_and_inherited": True,
            "scope_matches_final_bound_plan_and_existing_order": True,
            "original_inputs_outputs_and_checks_remain_in_force": True,
            "formal_ledger_is_single_writer": True,
        },
    })
    print(ref(HERE / "RELEASE.json"))


if __name__ == "__main__":
    main()
