"""Read back the isolated installation and archived regression without writing or launching tasks."""
from pathlib import Path
import json

from deploy import HERE, unpack
from release_entry import check_tree, require, signed_file, verified


def saved(name):
    return json.loads(signed_file(HERE/name)[0])


def main():
    build, install=saved("BUILD.json"),saved("INSTALL.json")
    tree=Path(install["root_path"])
    stamp=check_tree(tree,build["manifest_sha256"],install["path_binding_sha256"])
    require(stamp["entry_path"]==install["entry_path"],"ADOPTION_ENTRY_CHANGED")
    for name, source in unpack(build["bundle"]["sha256"],build["manifest_sha256"]).items():
        require(signed_file(tree/name)[0]==source,"INSTALLED_CONTENT_DIFFERS_FROM_BUNDLE")
    controls=saved("monthly.json")
    require(controls["status"]=="PREFLIGHT_REFERENCES_MATCH"
            and controls["identity"]=="f3f5256e61c7d4c1de18156043ba2b459cf217371ec8b789a11df9ae13074b0f"
            and not controls["production_start_authorized_by_this_readback"],"MONTHLY_READBACK_CHANGED")
    board=saved("daily.json")
    require(board["status"]=="BOARD_FINAL_PLAN_INCOMPLETE" and not board["allow_execution"]
            and not any(board["final_controls_present"].values()),"BOARD_REFUSAL_READBACK_CHANGED")
    for tag, code in {"build":0,"install":0,"verify-install":0,"verify-runtime":0,
                     "monthly":0,"daily":75,"observe-lock":0,"sandbox":0}.items():
        require((HERE/f"{tag}.exit").read_text().strip()==str(code),"COMMAND_EXIT_CHANGED "+tag)
    before=(HERE/"LOCK_BEFORE_INSTALL.lsof").read_text().splitlines()
    after=saved("observe-lock.json")
    old={int(x[1:]) for x in before if x.startswith("p")}
    require(old==set(after["observed_open_pids"]) and after["fiscal_binding"]["both_seen_by_lsof"]
            and after["flock_attempted"] is False,"SHARED_LOCK_OBSERVATION_CHANGED")

    result=saved("SANDBOX_DEPLOYMENT.json")
    require(result["status"]=="PASS_ISOLATED_INSTALL_UNINSTALL_AND_FALLBACK","SANDBOX_STATUS")
    raw={}
    for row in result["archived"]:
        raw[row["original"]]=verified(row["saved"])
    require(len(raw)==64,"NATIVE_ARCHIVE_COUNT_CHANGED")
    for key, expected_stages in (
        ("while_installed",[["month","daily"]]),("after_uninstall_original_fallback",[["month"],["daily"]]),
    ):
        run=result["runs"][key]
        require([event["roles"] for event in run["observed"]]==expected_stages,"SYNTHETIC_RUN_SEQUENCE_CHANGED")
        require(all(c["exit"]==0 for c in run["entry_points"].values()),"NONZERO_SYNTHETIC_ENTRY")
        for row in run["all_native_phases"].values():
            for code in (row["compute_exit"],row["check_exit"]):
                require(code["native_exit"]==code["supervisor_exit"]==0 and
                        any(json.loads(value)==code for name,value in raw.items() if name.endswith("/exit.json")),
                        "RAW_NATIVE_EXIT_CHANGED")
    runs=result["runs"]
    require(runs["install"]["readback"]["status"] == "INSTALLED_ISOLATED_VERSION"
            and runs["same_slot_idempotent"]["readback"]["status"]=="ALREADY_INSTALLED"
            and runs["uninstall"]["readback"]["status"]=="UNINSTALLED_ISOLATED_VERSION"
            and runs["final_uninstall"]["readback"]["status"]=="UNINSTALLED_ISOLATED_VERSION",
            "DEPLOYMENT_LIFECYCLE_CHANGED")
    require(all(runs[name]["exit"]==2 for name in ("reject_wrong_bundle","reject_copy_at_other_path",
                  "reject_path_pin","reject_removal_of_untracked_member"))
            and runs["reject_loading_into_foreign_runtime"]["exit"]==3,"REFUSAL_EVIDENCE_CHANGED")
    print("PASS installed package digest and path, 64 archived items, eight native phases, active lock readback and Board refusal")


if __name__=="__main__":
    main()
