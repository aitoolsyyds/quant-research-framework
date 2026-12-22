"""Exact isolated launch for the two frozen 2010/bucket 03 candidates."""
from contextlib import contextmanager
import fcntl
from math import ceil
from pathlib import Path
import subprocess
import sys

WORK = Path(__file__).resolve().parent
sys.path.insert(0, str(WORK.parent))
import resume_price265 as prior

E = prior.evidence
SCOPE = prior.ORIGINAL
CANDIDATES = (188611, 193155, 195651)
CTL = prior.FACTOR / "中控/新中控接手_2026-12-01"
AXIS = "PRICE265_formal_axis_current"
EVENT = "PRICE265_COMPLETE_BUCKETYEAR_ACCEPTED_V1"


def ledger():
    progress = CTL / "阶段进度百分比_当前.json"
    events = CTL / "验收记录.jsonl"
    fiscal = CTL / "自动财报162阶段验收索引_v1.json"
    paths = (progress, events, fiscal)
    before = [prior.pin(p) for p in paths]
    axis = prior.read(progress).get(AXIS, {})
    accepted = axis.get("accepted_scopes", {})
    from json import loads
    related = [loads(x) for x in events.read_bytes().splitlines()]
    bucket_events = [e for e in related if e.get("event") == EVENT]
    event_scopes = {e["scope_id"] for e in bucket_events}
    assert len(bucket_events) == len(event_scopes) and event_scopes == set(accepted)
    assert prior.SCOPE_ID not in accepted, "BUCKET_YEAR_ALREADY_POSTED"
    candidate_ids = {str(n) for n in CANDIDATES}
    duplicate_indicators = [
        i for i, row in enumerate(related, 1)
        if candidate_ids.intersection(
            str(row.get(k)) for k in ("native", "native_id", "security_id", "native_security_id")
        ) and ("PRICE265" in str(row.get("event", "")) or "PRICE265" in str(row.get("family", "")))
    ]
    assert not duplicate_indicators, "CANDIDATE_IN_PRIOR_TECHNICAL_EVENT"
    assert before == [prior.pin(p) for p in paths], "OFFICIAL_SNAPSHOT_CHANGED_DURING_READ"
    return dict(source_pins=before, complete_bucket_year_already_posted=False,
                matched_direct_native_events=0, official_bucket_year_count=len(accepted))


def context():
    E.g.release()
    item, = (r for r in prior.read(prior.GENERIC / "PLAN.json")["scopes"]
             if r["year"] == prior.YEAR and r["bucket"] == prior.BUCKET)
    return item, E.verify_expected(item)


def configure(native):
    assert native in CANDIDATES
    prior.NATIVE = native
    prior.RUN = WORK / f"2010_03_{native}"
    return prior.RUN


def old_attempt_paths(native):
    locations = [SCOPE, WORK.parent / f"2010_03_{native}"]
    found = []
    for location in locations:
        for path in [location / f"CHECK_{native}.json", location / "runs" / str(native),
                     location / "READBACK.json"]:
            if path.exists():
                found.append(str(path))
        for name in ("native", "segments"):
            found.extend(str(p) for p in (location / name).glob(str(native) + "*"))
    return sorted(found)


def duplicate_gate(native):
    assert not old_attempt_paths(native), "OUTSIDE_WAVE2_ATTEMPT_OR_OUTPUT_PRESENT"
    result = ledger()
    processes = subprocess.check_output(["ps", "-axww", "-o", "pid=,command="], text=True)
    assert not any(
        (str(SCOPE) in line or str(WORK.parent / "resume_price265.py") in line)
        and ("recover.py " in line or " compute" in line or " check" in line)
        for line in processes.splitlines()
    ), "LEGACY_SCOPE_WRITER_PRESENT"
    return result


def stage(native, item, original_context):
    run = configure(native)
    duplicate_gate(native)
    old, scope, targets, pre, expected, wanted, old_binding, oracle_phase = original_context
    full = prior.read(prior.GOAL / "technical_full_history_scope_v1/BUCKET_YEAR_SCOPE.json")
    bucket, = (r for r in full["rows"] if r["scope_id"] == prior.SCOPE_ID)
    job, = (r for r in E.original.doc(bucket["year_scope"])["jobs"] if r["native"] == native)
    days = targets["targets"][str(native)]
    assert job["component_keys"] == 316 * len(days)
    assert job["observation_dates_sha256"] == E.digest(days)
    assert item["keys"] == bucket["keys"] == scope["component_keys"]
    assert len({tuple(x) for x in pre["catalog_components"]}) == 316
    samples = [r for r in wanted if r["key"][1] == f"SHARADAR:{native}"]
    assert len(samples) == {188611: 0, 193155: 8, 195651: 4}[native]
    assert all(r["key"][0] in days for r in samples)
    run.mkdir()
    originals = [prior.pin(old / name) for name in prior.CONTROLS]
    for ref in originals:
        src = E.checked(ref)
        with (run / src.name).open("xb") as output:
            output.write(src.read_bytes())
    (run / "recover.py").write_text(
        "from pathlib import Path\nimport sys\n"
        "sys.path.insert(0, str(Path(__file__).resolve().parents[1]))\n"
        "from launch import configure, prior\n"
        f"configure({native})\nfrom run_wave5 import worker\nworker()\n",
        encoding="utf-8",
    )
    complete, = (r for r in scope["input_controls"] if r["path"].endswith("/INPUT_COMPLETE.json"))
    # The producer's digest is ordered, independently of the order of the copied controls.
    binding_names = ("SCOPE_READY.json", "TARGETS.json", "PRESPECIFIED_READY.json", "EXPECTED_READY.json")
    binding = E.digest([*(prior.pin(run / name) for name in binding_names), complete, *scope["parts"]])
    blocks = ceil(len(days) / 4)
    prior.write(run / "PREFLIGHT.json", {
        "scope": prior.SCOPE_ID, "native": native, "original_controls": originals,
        "generic_release": prior.pin(prior.GENERIC / "RELEASE.json"),
        "production_binding": binding, "old_binding": old_binding,
        "oracle_exit": oracle_phase, "expected": prior.pin(old / "EXPECTED_READY.json"),
        "ordered_dependencies": expected["ordered_dependencies"],
        "qualification_array": scope["qual_npz"], "qualification_index": scope["qual_index"],
        "carrier_controls": scope["input_controls"], "calendar": scope["calendar"],
        "price_parts": scope["parts"], "part_bytes": scope["prepared_bytes"],
        "target_days": days, "component_keys": job["component_keys"], "blocks": blocks,
        "max_new_blocks_per_phase": 12, "compute_phases_at_most": ceil(blocks / 12),
        "prespecified_keys": [r["key"] for r in samples],
        "phase_rss_cap_bytes": prior.CAP, "threads": 2, "shared_lock": str(prior.LOCK),
        "launch_script": prior.pin(Path(__file__).resolve()),
        "pinned_phase_implementation": prior.pin(Path(prior.__file__).resolve()),
        "recover_entry": prior.pin(run / "recover.py"),
        "commands": {mode: [sys.executable, "-B", "-u", str(Path(__file__).resolve()), mode, str(native)]
                     for mode in ("preflight", "compute", "readback")},
        "formal_credit": 0,
    })


def check_manifest(native):
    run = configure(native)
    manifest = prior.verify_staged()
    for name in ("launch_script", "pinned_phase_implementation", "recover_entry"):
        ref = manifest[name]
        assert prior.pin(Path(ref["path"])) == ref
    adapter = E.g.bound("adapter", run)
    _, _, _, _, request, _, _, targets = adapter.basis(native)
    assert targets == {native: manifest["target_days"]}
    assert request["input_manifest_sha256"] == manifest["production_binding"]
    assert request["component_keys"] == manifest["component_keys"]
    assert request["rss_cap"] == manifest["phase_rss_cap_bytes"] and request["threads"] == manifest["threads"]
    return manifest


@contextmanager
def compute_lease():
    # This command is for later activation. Every child inherits the same flock.
    with prior.LOCK.open("a") as lease:
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield lease


def phase_or_reuse(lease, mode, task):
    if (prior.RUN / "native" / task).exists():
        E.original.phase(prior.RUN, task, mode)
    else:
        prior.phase(lease, mode, task)


def compute(native):
    with compute_lease() as lease:
        duplicate_gate(native)
        manifest = check_manifest(native)
        (prior.RUN / "tmp").mkdir(exist_ok=True)
        for i in range(1, manifest["compute_phases_at_most"] + 1):
            task = f"{native}_segment{i:03d}"
            phase_or_reuse(lease, "compute", task)
            result = prior.read(prior.RUN / "segments" / (task + ".json"))["result"]
            if result["complete"]:
                break
        assert result["complete"], "INCOMPLETE_AFTER_FROZEN_PHASE_COUNT"
        phase_or_reuse(lease, "check", str(native))


def readback(native):
    duplicate_gate(native)
    manifest = check_manifest(native)
    run = prior.RUN
    original_checked = E.original.checked

    def checked(ref):
        path = Path(ref["path"])
        if path.is_relative_to(run):
            assert path.resolve(strict=True) == path and prior.pin(path) == ref
            return path
        return original_checked(ref)

    E.original.checked = checked
    target, scope, expected = (prior.read(run / name) for name in
                               ("TARGETS.json", "SCOPE_READY.json", "EXPECTED_READY.json"))
    wanted = expected["expected_rows"] + expected["stc_expected_rows"]
    record, states = E.native_reader(prior.BUCKET)(
        run, target, scope, expected, wanted, manifest["production_binding"], native, run,
    )
    assert record["keys"] == manifest["component_keys"] and record["samples"] == len(manifest["prespecified_keys"])
    prior.write(run / "READBACK.json", dict(record=record, states=dict(states), formal_credit=0))


if __name__ == "__main__":
    command, numeral = sys.argv[1:]
    native = int(numeral)
    if command == "preflight":
        duplicate_gate(native)
        result = check_manifest(native)
        print(f"native={native} keys={result['component_keys']} blocks={result['blocks']} producer_calls=0")
    else:
        {"compute": compute, "readback": readback}[command](native)
