"""Independently verify replayable patch and archived sandbox evidence."""
import argparse
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory

from acceptance import CATALOG, HERE, bound, doc, ref, require

MODES = {
    "PAIR": "inherited-pair", "LEGACY": "legacy-serial",
    "OLD_CORE": "candidate-serial-old-core", "NEW_CORE": "candidate-serial-new-core",
}


def artifacts(report, directory):
    archive = HERE / directory
    archived = {}
    for item in report["native_artifacts"]:
        copy = item["archived"]
        require(archive in Path(copy["path"]).parents, "Archive escaped its lane")
        archived[item["native_path"]] = bound(copy)
    require(len(archived) == len(report["native_artifacts"]) ==
            sum(p.is_file() for p in archive.rglob("*")), "Archived evidence set changed")
    return archived


def phase(exits, record, code):
    require(record["native_exit"] == record["supervisor_exit"] == code, "Native exit mismatch")
    require(any(doc(p) == record for p in exits if p.name == "exit.json"), "Raw native exit absent")


def verify_modes(release):
    count = 0
    for tag, mode in MODES.items():
        name = "SANDBOX_" + tag
        report = doc(HERE / (name + ".json"))
        require(report["chosen_version"] == mode and report["version_catalog"] == ref(CATALOG)
                and report["status"] == "PASS_SYNTHETIC_INTEGRATION", "Sandbox selection mismatch")
        archive = artifacts(report, name + ".native")
        require(len(archive) == 27, "Native phase artifact count changed")
        pair = mode == "inherited-pair"
        require((report["computed_overlap_seconds"] > 0) == pair, "Unexpected overlap")
        require(report["held_after_native_readback"] == "DENIED"
                and report["available_after_close"] == "ACQUIRED"
                and report["private_available_after_close"] == {"month": "ACQUIRED", "daily": "ACQUIRED"},
                "Incorrect lease lifetime")
        for gate in report["at_gate"]:
            require(gate["outside_probe"] == "DENIED"
                    and gate["private_probes"] == dict.fromkeys(gate["roles"], "DENIED"), "Incorrect live lock probe")
        for role, output in report["native_readback"].items():
            for record in (output["compute_exit"], output["check_exit"]):
                phase(list(archive.values()), record, 0)
                for original in record["proofs"].values():
                    require(ref(archive[original["path"]])["sha256"] == original["sha256"], "Nature of native proof changed")
            checked = [doc(path) for path in archive.values() if path.name == "receipt.json" and role in path.parts]
            require(len(checked) == 1 and checked[0]["status"] == "passed" and checked[0]["complete"]
                    and checked[0]["observed"]["counts"] == output["coverage"], "Raw independent receipt mismatch")
            require(all(x["checked"] == x["expected"] == 2 and x["differences"] == 0
                        for x in output["coverage"].values()), "Unexpected independent coverage")
        expected = {**release[mode]["modules"],
                    "run_once.py":release[mode]["monthly_phase_supervisor"], **release["fixture"]}
        observed = {Path(row["path"]).name:row["sha256"] for row in report["runtime_snapshot"]["exact_runtime"]}
        require(observed == {n:item["sha256"] for n,item in expected.items()}, "Loaded runtime differs from release")
        count += len(archive)
    return count


def verify_recovery():
    recovery = doc(HERE / "SANDBOX_RECOVERY.json")
    paths = artifacts(recovery, "SANDBOX_RECOVERY.native")
    require(recovery["status"] == "PASS_SYNTHETIC_RESUME_AND_REJECTIONS" and recovery["catalog"] == ref(CATALOG),
            "Recovery version mismatch")
    retry = recovery["recovery"]
    before, after = (retry[k] for k in ("checkpoint_before", "checkpoint_after"))
    require(before == after and ref(paths[before["path"]])["sha256"] == before["sha256"],
            "Committed checkpoint changed")
    interrupt = retry["interruption"]
    failed = interrupt["compute"]
    require(interrupt["signal"] == "SIGTERM" and interrupt["entry_exit"] != 0 and failed["supervisor_exit"] != 0
            and any(doc(p) == failed for p in paths.values() if p.name == "exit.json"), "Native interruption missing")
    require(retry["resume"]["entry_exit"] == 0, "Native resume entry failed")
    for record in (retry["resume"]["compute"], retry["resume"]["check"]):
        require(record["mode"] == "checkpoint", "Checkpoint mode not retained")
        phase(list(paths.values()), record, 0)
    denied = recovery["rejections"]
    require(set(denied) == {"different_inode","noncanonical_alias","inside_private_state","unheld","foreign_owner"}
            and all(v["exit"] == 1 and v["no_native_launch"] for v in denied.values())
            and denied["foreign_owner"]["third_party_holder_pid"] > 0
            and denied["foreign_owner"]["third_party_holder_exit"] == 0, "Unauthorized native launch")
    return len(paths)


def replay_patch(release):
    original = bound(release["legacy-serial"]["monthly_phase_supervisor"])
    patch = bound(release["supervisor_delta"])
    candidate = bound(release["inherited-pair"]["monthly_phase_supervisor"])
    with TemporaryDirectory(prefix="wave13-patch-replay-") as tmp:
        root = Path(tmp).resolve()
        work = root / original.parent.name / original.name
        work.parent.mkdir()
        shutil.copyfile(original, work)
        forward = subprocess.run(["patch","-p1","-i",str(patch)], cwd=root,capture_output=True,timeout=8)
        require(forward.returncode == 0 and ref(work)["sha256"] == ref(candidate)["sha256"],
                "Forward patch did not reproduce candidate byte-for-byte")
        reverse = subprocess.run(["patch","-R","-p1","-i",str(patch)], cwd=root,capture_output=True,timeout=8)
        require(reverse.returncode == 0 and ref(work)["sha256"] == ref(original)["sha256"],
                "Reverse patch did not reproduce original byte-for-byte")


def main(digest):
    require(ref(CATALOG)["sha256"] == digest, "UNAPPROVED_VERSION_CATALOG")
    release = doc(CATALOG)
    for mode in MODES.values():
        row = release[mode]
        for pin in (*row["modules"].values(), row["monthly_phase_supervisor"]):
            bound(pin)
    replay_patch(release)
    count = verify_modes(release) + verify_recovery()
    for tag in ("build","pair","legacy","oldcore","newcore","recovery","regression"):
        require((HERE / f"{tag}.exit").read_text().strip() == "0", f"{tag} did not exit 0")
    regressions=(HERE / "regression.log").read_text()
    require("Ran 33 tests" in regressions and regressions.rstrip().endswith("OK"), "Native regression suite changed")
    require((HERE/"rejected_catalog.exit").read_text().strip()=="1"
            and "UNAPPROVED_VERSION_CATALOG" in (HERE/"rejected_catalog.log").read_text()
            and not (HERE/"SANDBOX_REJECTED_CATALOG.json").exists()
            and not (HERE/"SANDBOX_REJECTED_CATALOG.native").exists(), "Bad manifest started execution")
    print(f"PASS {count} archived files, 16 native integration phases, checkpoint retry, five rejections, 33 scheduler tests, and patch replay")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("catalog_sha256")
    main(parser.parse_args().catalog_sha256)
