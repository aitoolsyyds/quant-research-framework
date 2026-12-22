"""Run actual entrypoint refusals and isolated manifest path refusals."""
from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp

from restore_bundle import EXPANDED, HERE, INCOMING, JOBS, load_compatible, need, pin, preflight


def main():
    fixture = Path(mkdtemp(prefix="boundary-cases-", dir=HERE)).resolve()
    seals = json.loads((EXPANDED / "BOUNDED_BUNDLES_SUMMARY.json").read_bytes())
    bundle, = (r for r in seals["bounded_bundles"] if r["label"] == "bundle-1")
    archive = bundle["archives"]["frame"]["archive_ref"]
    digest = archive["sha256"]
    suffix = fixture.name.removeprefix("boundary-cases-")
    occupied = JOBS / f"sentinel-{suffix}"
    occupied.mkdir()
    stamp = occupied / "guard.txt"
    stamp.write_text("existing destination must survive\n")
    sentinel = pin(stamp)
    link = JOBS / f"symlink-{suffix}"
    link.symlink_to(occupied, target_is_directory=True)
    source = Path(archive["path"])
    intake_link = INCOMING / f"{suffix}-symlink.zst"
    intake_link.symlink_to(source)
    changed = bytearray(source.read_bytes())
    changed[8192] ^= 1
    corrupt = INCOMING / f"{suffix}-wrong-sha.zst"
    corrupt.write_bytes(changed)
    expected_device = JOBS.stat().st_dev
    alternate_device = Path("/dev").stat().st_dev
    need(alternate_device != expected_device, "NEED_DISTINCT_OBSERVED_DEVICE")
    no_dest = JOBS / f"must-not-create-{suffix}"
    bad = [
        ("symlink-destination", str(link), digest, [], "RESTORE_REFUSES_SYMLINK_OR_NONPRIVATE_TARGET"),
        ("path-traversal", str(JOBS / ".." / "jobs" / no_dest.name), digest, [], "RESTORE_TARGET_MUST_BE_EXACT_ABSOLUTE_PRIVATE_PATH"),
        ("existing-destination", str(occupied), digest, [], "RESTORE_TARGET_ALREADY_EXISTS"),
        ("wrong-device", str(no_dest), digest, ["--expected-device", str(alternate_device)], "RESTORE_WRONG_DEVICE"),
        ("wrong-attempt-sha", str(no_dest), "0" * 64, [], "RESTORE_EXACT_ARCHIVE_SHA_REQUIRED"),
        ("same-size-wrong-archive-sha", str(no_dest), digest, ["--intake", str(corrupt)], "ARCHIVE_BYTES_OR_SHA_MISMATCH"),
        ("symlink-intake", str(no_dest), digest, ["--intake", str(intake_link)], "RESTORE_REFUSES_NONPRIVATE_INTAKE"),
    ]
    observations = []
    for case, target, supplied, extra, reason in bad:
        cmd = [sys.executable, "-B", str(HERE / "restore_bundle.py"), "bundle-1", target, "--expect-sha256", supplied, *extra]
        child = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        decoded = json.loads(child.stdout)
        need(child.returncode == 75 and decoded == {"status": "RESTORE_REFUSED", "reason": reason}
             and not child.stderr, "EXPECTED_NATIVE_REFUSAL:" + case)
        observations.append({"case": case, "argv": cmd, "actual_exit": child.returncode, "readback": decoded})
    need(pin(stamp) == sentinel and not no_dest.exists() and pin(source) == archive,
         "NEGATIVE_TARGET_OR_ARCHIVE_CHANGED")
    _, _, _, good, _ = preflight("bundle-1", None, digest)
    cold, _, _ = load_compatible()
    sample = next(iter(good["members"]))
    attacks = []
    malicious_rel = deepcopy(good)
    malicious_rel["members"][sample + "/../outside"] = malicious_rel["members"].pop(sample)
    malicious_owner = deepcopy(good)
    malicious_owner["members"][sample]["original"] = str(source)
    for attack, attempted, reason in (
        ("logical-relative-traversal", malicious_rel, "RESTORE_INVALID_MEMBER_RELATIVE_PATH"),
        ("logical-absolute-owner-substitution", malicious_owner, "RESTORE_EXACT_ORIGINAL_ABSOLUTE_OWNER_MAPPING_REQUIRED"),
    ):
        try:
            cold.validate_mapping(attempted, {"scopes": good["scopes"], "source": {"files": len(good["members"])}}, no_dest)
        except ValueError as error:
            need(str(error) == reason, "WRONG_NATIVE_MAPPING_REJECTION")
        else:
            raise ValueError("INVALID_LOGICAL_PATH_ADMITTED")
        attacks.append({"case": attack, "real_original_mapping_function_rejection": reason})
    return {"status": "ACTUAL_CLI_AND_ORIGINAL_LOGICAL_PATH_REFUSALS", "cli": observations, "manifest": attacks,
            "existing_target_sentinel": sentinel, "original_archive": archive,
            "device_expected": expected_device, "device_of_unapproved_dev_fixture": alternate_device,
            "attempted_mount_or_cross_device_restore": False, "production_lock_opened": False,
            "original_source_written": False}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
