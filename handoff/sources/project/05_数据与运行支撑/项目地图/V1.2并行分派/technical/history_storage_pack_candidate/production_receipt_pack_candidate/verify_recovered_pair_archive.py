"""Exercise the existing frame archive with the two newly recovered security-years."""
from argparse import ArgumentParser, Namespace
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp


HERE = Path(__file__).resolve().parent
EXPANDED = HERE.parent / "frame_repack_expanded_candidate"
TECHNICAL = HERE.parents[1]
ATTEMPT = TECHNICAL / "paired_2010_188808_2011_198252_candidate/after_board_recovery_candidate/attempt-001"
ACCEPTED = ATTEMPT / "MODERATOR_ACTUAL_TECH265_ACCEPTED_084158.json"
AXES = ((188808, "2010"), (198252, "2011"))
EXPECTED_KEYS = 79_632

sys.path.insert(0, str(EXPANDED))
import freeze
import measure
import run_serial

need, pin, read = freeze.need, freeze.pin, freeze.original_json


def pinned(ref):
    return read(Path(ref["path"]), ref)[1]


def selection():
    accepted, summary = read(ACCEPTED)
    pair_ref, release_ref = summary["original_pair_result"], summary["same_inode_release"]
    pair, release = pinned(pair_ref), pinned(release_ref)
    physical = pinned(summary["physical_two_years"])
    need(pair["status"] == "BOTH_ORIGINAL_LANES_PASSED" and pair["formal_credit"] == 0
         and release["pair_result"] == pair_ref and release["closed"] is True and release["lease"] == pair["lease"],
         "MISSING_ACTUAL_PAIR_OR_RELEASE")
    evidence = [accepted, pair_ref, release_ref, summary["physical_two_years"]]
    scopes = []
    for native, year in AXES:
        original = physical["securities"][str(native)]
        lane = pair["lanes"][str(native)]
        wait = pinned(lane["actual_parent_wait"])
        need(lane["success"] is True and wait["source"] == "ACTUAL_PARENT_WAIT" and wait["native_exit"] == 0,
             "MISSING_ACTUAL_LANE_STOP")
        evidence.append(lane["actual_parent_wait"])
        for ref in lane["original_native_waits"].values():
            state = pinned(ref)
            need(state["source"] == "OWN_SUBPROCESS_WAIT" and state["native_exit"] == 0,
                 "MISSING_ACTUAL_ORIGINAL_A_OR_B")
            evidence.append(ref)
        ready = original["ready"]
        root = Path(ready["path"]).parent
        manifest = pinned(ready)
        scope_ref, scope = read(root / "SCOPE.json")
        child, = manifest["natives"]
        nested = pinned(child)
        need(root.is_relative_to(freeze.GOAL) and original["year"] == year and original["blocks"] == 63
             and original["keys"] == manifest["keys"] == nested["keys"] == EXPECTED_KEYS
             and manifest["binding"] == nested["binding"] == scope and scope["scope"] == [native],
             "EXACT_ACTUAL_RECOVERED_YEAR_REQUIRED")
        by_path = lambda records: {item["path"]: item for item in records}
        need(len(original["block_commits"]) == len(nested["blocks"]) == 63
             and by_path(original["block_commits"]) == by_path(nested["blocks"])
             and len(by_path(nested["blocks"])) == 63, "PHYSICAL_READBACK_AND_READY_DISAGREE")
        files = {ref["path"]: ref for ref in (ready, scope_ref, child)}
        dates = []
        for ref in nested["blocks"]:
            block = pinned(ref)
            need(block["binding"] == scope and block["native"] == native and len(block["tables"]) == 7,
                 "BLOCK_READY_BINDING_DRIFT")
            files[ref["path"]] = ref
            for artifact in (*block["tables"].values(), block["window"]):
                need(files.setdefault(artifact["path"], artifact) == artifact, "SHARED_FILE_PIN_DRIFT")
            dates.extend(block["dates"])
        catalogue_ref, catalogue = read(freeze.GOAL / "technical_full_history_scope_v1" / f"{year}.json")
        job, = (item for item in catalogue["jobs"] if item["native"] == native)
        date_digest = freeze.sha(json.dumps(sorted(dates), separators=(",", ":")).encode())
        need(len(dates) == len(set(dates)) == original["physical_dates"] == job["observations"] == 252
             and date_digest == job["observation_dates_sha256"], "ACTUAL_DATES_DRIFT")
        evidence.append(catalogue_ref)
        label = f"{year}-{native}"
        members = {}
        for name, ref in files.items():
            path = Path(name)
            metadata = freeze.stamp(path)
            need(path.is_relative_to(root) and path.resolve() == path and metadata[2] == ref["bytes"],
                 "NONCANONICAL_MEMBER_OR_SIZE_DRIFT")
            members[f"{label}/{path.relative_to(root).as_posix()}"] = ref | {"stamp": metadata}
        need(len(members) == 508, "EXACT_PHYSICAL_FILES_REQUIRED")
        scopes.append({"year": year, "native": native, "label": label, "keys": EXPECTED_KEYS, "blocks": 63,
                       "original_root": str(root), "members": members, "fixed_numeric_samples": 0})
    return {"scopes": scopes, "approved_inputs": evidence}


def read_selection(home):
    ref, value = read(home / "SELECTION.json")
    measure.SELECTION = Path(ref["path"])
    measure.SELECTION_SHA = ref["sha256"]
    return ref, value


def cold_readback(home, run, label, result_ref, result):
    sys.path.insert(0, str(EXPANDED / "cross_root_restore_candidate"))
    import restore_bundle as reader
    _, frozen = read_selection(home)
    scope, = (scope for scope in frozen["scopes"] if scope["label"] == label)
    manifest = {"format": "TECH265-PACK-V1",
                "scopes": [{k: scope[k] for k in ("label", "keys", "year", "native", "blocks", "original_root")}],
                "members": {name: {"original": item["path"], "bytes": item["bytes"], "sha256": item["sha256"]}
                            for name, item in scope["members"].items()}}
    archive = run / "frame.zst"
    ref = result["results"]["frame"]["archive"]
    need(pin(archive) == ref, "ORIGINAL_PACKAGED_ARCHIVE_CHANGED")

    def preflight(bundle, override, expected):
        need(bundle == label and override is None and expected == ref["sha256"], "EXACT_ADMITTED_PROBE_ARCHIVE")
        return archive, ref, result, manifest, [*frozen["approved_inputs"], result_ref]

    reader.preflight = preflight
    reader.JOBS = run / "cold-jobs"
    reader.JOBS.mkdir()
    saved = reader.JOBS / "restored"
    reader.restore(Namespace(bundle=label, intake=None, destination=str(saved), expect_sha256=ref["sha256"],
                             expected_device=reader.JOBS.stat().st_dev))


def parent():
    home = Path(mkdtemp(dir=HERE, prefix="recovered-pair-"))
    value = selection()
    run_serial.write(home / "SELECTION.json", value)
    print(str(home), flush=True)
    for scope in value["scopes"]:
        label = scope["label"]
        run = home / label
        run.mkdir()
        for phase in ("measure", "cold"):
            argv = [sys.executable, "-B", str(Path(__file__).resolve()), phase, str(home), label]
            with (run / f"{phase}.stdout").open("xb") as out, (run / f"{phase}.stderr").open("xb") as err:
                with subprocess.Popen(argv, cwd=HERE, stdout=out, stderr=err, start_new_session=True,
                                      env=os.environ | run_serial.ENV | {"TMPDIR": str(run)}) as child:
                    run_serial.write(run / f"{phase}.LAUNCH.json", {"pid": child.pid, "argv": argv})
                    result = child.wait()
            run_serial.write(run / f"{phase}.WAIT.json", {"pid": child.pid, "native_exit": result})
            need(result == 0, f"{label} {phase} exited {result}, see {run}")


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("paired", "measure", "cold"))
    parser.add_argument("home", nargs="?", type=Path)
    parser.add_argument("label", nargs="?")
    args = parser.parse_args()
    if args.phase == "paired":
        need(args.home is args.label is None, "PAIRED_INVOCATION_TAKES_NO_OWNER")
        return parent()
    home = args.home
    need(home.parent == HERE and home.resolve() == home and home.name.startswith("recovered-pair-"),
         "EXACT_FRESH_PRIVATE_RUN")
    ref, value = read_selection(home)
    label = args.label
    scope, = (scope for scope in value["scopes"] if scope["label"] == label)
    run = home / scope["label"]
    if args.phase == "measure":
        return measure.experiment(run, label)
    result_path = run / "measure.stdout"
    raw = result_path.read_bytes()
    result_ref, result = pin(result_path, raw), json.loads(raw)
    need(result["selection_sha256"] == ref["sha256"] and result["keys"] == scope["keys"]
         and result["status"] == "PASS_ALL_MEMBERS_RESTORED_AND_SHA_VERIFIED_FROM_DISK",
         "EXACT_MEASUREMENT_NOT_COMPLETE")
    return cold_readback(home, run, label, result_ref, result)


if __name__ == "__main__":
    main()
