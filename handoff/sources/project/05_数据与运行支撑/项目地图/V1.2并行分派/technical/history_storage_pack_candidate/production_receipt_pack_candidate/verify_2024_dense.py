"""Exercise the existing lossless frame archive on two new dense, accepted 2024 outputs."""
from argparse import Namespace
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import mkdtemp
import time

HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.parent / "frame_repack_expanded_candidate"
sys.path.insert(0, str(PREVIOUS))
import freeze
import measure
import run_serial

PAIR = (110110, 110555)
LABEL = "2024-dense-pair"


def scopes_from(selection):
    scopes = selection["scopes"]
    active = tuple(s["native"] for s in scopes)
    freeze.need(active in (PAIR, (PAIR[0],), (PAIR[1],))
                and all(s["label"] == f"2024-{s['native']}" and s["keys"] == 79_632
                        and s["days"] == 252 and len(s["members"]) == 508 for s in scopes),
                "EXACT_DENSE_ORIGINAL_RECEIPT_SCOPES")
    return scopes


def child(run):
    selection = run.parent / "SELECTION.json"
    expected = sys.argv[3]
    ref, selected = freeze.original_json(selection)
    freeze.need(ref["sha256"] == expected, "SELECTION_CHANGED")
    measure.SELECTION = selection
    measure.SELECTION_SHA = expected
    measure.BOUNDED_BUNDLES = {LABEL: tuple(s["label"] for s in scopes_from(selected))}
    measure.experiment(run, LABEL)


def parent(natives):
    home = Path(mkdtemp(prefix="dense-2024-", dir=HERE)).resolve()
    progress_ref, progress = freeze.original_json(freeze.PROGRESS)
    scopes = scopes_from({"scopes": [freeze.scope("2024", native, "unseen-dense-252-trading-days", progress)
                                    for native in natives]})
    freeze.need(freeze.pin(freeze.PROGRESS) == progress_ref, "DENSE_SCOPE_OR_PROGRESS_CHANGED")
    selection = home / "SELECTION.json"
    run_serial.write(selection, {
        "inventory": progress_ref, "scopes": scopes, "measured_new_factor_calls": 0,
        "parent": str(Path(__file__).resolve()), "method": freeze.pin(PREVIOUS / "measure.py"),
    })
    selection_ref = freeze.pin(selection)
    run = home / LABEL
    run.mkdir()
    command = [sys.executable, "-B", str(Path(__file__).resolve()), "child", str(run), selection_ref["sha256"]]
    print(home, flush=True)
    with (run / "CHILD_STDOUT.json").open("xb") as output, (run / "CHILD_STDERR.log").open("xb") as errors:
        process = subprocess.Popen(command, stdout=output, stderr=errors,
                                   env=os.environ | run_serial.ENV | {"TMPDIR": str(run)},
                                   start_new_session=True)
        run_serial.write(run / "LAUNCH.json", {
            "pid": process.pid, "argv": command, "at": datetime.now(timezone.utc).isoformat(),
            "selection": selection_ref,
        })
        started = time.monotonic()
        peak_rss = 0
        while process.poll() is None:
            peak_rss = max(peak_rss, run_serial.group(process.pid))
            if peak_rss > run_serial.RSS_LIMIT or time.monotonic() - started > run_serial.WALL_SECONDS:
                os.killpg(process.pid, signal.SIGTERM)
                break
            time.sleep(.35)
        try:
            status = process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            status = process.wait(timeout=8)
        run_serial.write(run / "WAIT.json", {
            "pid": process.pid, "exit": status, "at": datetime.now(timezone.utc).isoformat(),
            "source": "OWN_SUBPROCESS_WAIT", "max_observed_process_group_rss_bytes": peak_rss,
        })
    if status != 0:
        raise SystemExit(status)
    result = json.loads((run / "CHILD_STDOUT.json").read_bytes())
    freeze.need(result["keys"] == 79_632 * len(scopes) and result["source_members"] == 508 * len(scopes)
                and result["selection_sha256"] == selection_ref["sha256"]
                and result["status"] == "PASS_ALL_MEMBERS_RESTORED_AND_SHA_VERIFIED_FROM_DISK",
                "ORIGINAL_MEASURE_NOT_COMPLETE")
    print({mode: item["allocated_bytes_per_key"] for mode, item in result["results"].items()}, flush=True)


def cold_readback(home):
    freeze.need(home.parent == HERE and home.name.startswith("dense-2024-") and home.is_dir(),
                "EXPECTED_MEASUREMENT_DIRECTORY")
    sys.path.insert(0, str(PREVIOUS / "cross_root_restore_candidate"))
    import restore_bundle as reader

    run = home / LABEL
    selection_ref, selection = freeze.original_json(home / "SELECTION.json")
    launch_ref, launch = freeze.original_json(run / "LAUNCH.json")
    wait_ref, wait = freeze.original_json(run / "WAIT.json")
    result_ref, result = freeze.original_json(run / "CHILD_STDOUT.json")
    freeze.need(launch["selection"] == selection_ref and launch["pid"] == wait["pid"]
                and wait["exit"] == 0 and wait["source"] == "OWN_SUBPROCESS_WAIT"
                and result["status"] == "PASS_ALL_MEMBERS_RESTORED_AND_SHA_VERIFIED_FROM_DISK"
                and result["selection_sha256"] == selection_ref["sha256"],
                "EXPECTED_SCOPE_AND_REAL_MEASURE_EXIT")
    archive_ref = result["results"]["frame"]["archive"]
    archive = run / "frame.zst"
    freeze.need(freeze.pin(archive) == archive_ref, "DENSE_FRAME_ARCHIVE_CHANGED")

    scopes, members, approvals = [], {}, [selection_ref, launch_ref, wait_ref, result_ref]
    for scope in scopes_from(selection):
        for phase in [*scope["a"], scope["b"]]:
            _, native_wait = freeze.original_json(Path(phase["wait"]["path"]), phase["wait"])
            _, native_launch = freeze.original_json(Path(phase["launch"]["path"]), phase["launch"])
            freeze.need(native_wait["source"] == "OWN_SUBPROCESS_WAIT" and native_wait["native_exit"] == 0
                        and native_wait["pid"] == native_launch["pid"] == phase["pid"],
                        "FROZEN_ORIGINAL_A_AND_B_WAITS")
            approvals.extend((phase["wait"], phase["launch"]))
        scopes.append({k: scope[k] for k in ("label", "keys", "year", "native", "blocks", "original_root")})
        members.update({name: {"original": item["path"], "bytes": item["bytes"], "sha256": item["sha256"]}
                        for name, item in scope["members"].items()})
    freeze.need(result["keys"] == sum(s["keys"] for s in scopes)
                and result["source_members"] == len(members), "DENSE_EXPECTED_KEYS_AND_MEMBERS")
    manifest = {"format": "TECH265-PACK-V1", "scopes": scopes, "members": members}
    measure.SELECTION_SHA = selection_ref["sha256"]

    def preflight(label, override, expected):
        freeze.need(label == LABEL and override is None and expected == archive_ref["sha256"],
                    "EXACT_DENSE_SEALED_ARCHIVE_REQUIRED")
        return archive, archive_ref, result, manifest, approvals

    reader.preflight = preflight
    reader.JOBS = home / "cold-jobs"
    reader.JOBS.mkdir(exist_ok=True)
    reader.restore(Namespace(bundle=LABEL, intake=None, destination=str(reader.JOBS / "readback"),
                             expect_sha256=archive_ref["sha256"], expected_device=reader.JOBS.stat().st_dev))


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "child":
        run = Path(sys.argv[2]).resolve()
        freeze.need(run.is_relative_to(HERE) and run.name == LABEL and run.is_dir(), "PRIVATE_MEASUREMENT_ROOT")
        child(run)
    elif len(sys.argv) == 3 and sys.argv[1] == "cold-readback":
        cold_readback(Path(sys.argv[2]).resolve())
    elif len(sys.argv) == 3 and sys.argv[1] == "single" and int(sys.argv[2]) in PAIR:
        parent((int(sys.argv[2]),))
    elif sys.argv[1:] == ["pair-probe"]:
        parent(PAIR)
    else:
        freeze.need(len(sys.argv) == 1, "UNKNOWN_MEASUREMENT_COMMAND")
        for native in PAIR:
            parent((native,))
