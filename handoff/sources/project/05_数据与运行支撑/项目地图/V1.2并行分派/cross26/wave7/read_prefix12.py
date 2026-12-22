"""Run the pinned original comparison on the six retained 2010 B12 pairs."""

from collections import Counter
from datetime import datetime
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import subprocess
import sys

import numpy as np


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave1"))
from inventory import FACTOR, GOAL, process_identity
from rehearse_post import AXIS, OFFICIAL, S, reconcile
from replay_bucket37 import pin, read, referenced

PIPE = FACTOR / "本地自动流水线_2026-12-03/other39_cross26"
STREAM = GOAL / "cross26_check_stream_v3"
V6 = GOAL / "cross26_block_continuation_candidate_v6"
PRIOR = GOAL / "cross26_2012_segment080_orphan_artifact_check_v2/recover.py"
LANE = GOAL / "cross26_2010_execution_v1/lane_1"
TASK = "cross26.12.2010"
NATIVE = LANE / "native" / TASK
OUTPUT = LANE / "outputs/bucket_12"
OFFSETS = tuple(range(0, 48, 8))


def read_array(ref):
    path = Path(ref["path"])
    assert pin(path) == ref
    return np.load(path, allow_pickle=False)


def source_status():
    launched = read(NATIVE / "compute.launch.json")
    assert launched["argv"][-3:] == [str(LANE / "recover.py"), "compute", TASK]
    assert process_identity(launched["pid"]) != tuple(launched["identity"])
    assert not (NATIVE / "compute.exit.json").exists() and not (OUTPUT / "RESULT_READY.json").exists()
    proc = subprocess.run(["lsof", "-nP", "-Fp", "+d", str(OUTPUT)],
                          text=True, capture_output=True, check=False)
    assert proc.returncode == 1 and not proc.stdout.strip() and not proc.stderr.strip(), proc
    return launched


def write(path, body):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(body, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def pair_paths():
    return [OUTPUT / name for offset in OFFSETS
            for name in (f"part{offset:03d}.jsonl.gz", f"ranks{offset:03d}.json.gz")]


def compare_prefix(job, request, gold, capsule, members, target):
    sys.path[:0] = [str(PIPE), str(STREAM), str(V6)]
    import check as original
    from adapter import partial_checker
    from check_entry import source_function
    from stream_trace import stream_trace

    assert Path(original.__file__) == PIPE / "check.py"
    refs = request["input"]
    with read_array(refs["output_mask"]) as mask:
        bucket = mask["native"] % 64 == 12
        dates = [day for day, states in zip(mask["observations"].tolist(), mask["state"], strict=True)
                 if np.any(states[bucket] == 1)]
    assert len(dates) == request["scope"]["output_sessions"] == 252
    selected = set(dates[:48])
    samples = {tuple(row["key"]): row for row in gold["values"] if row["key"][0] in selected}
    states, actual_clocks, digest = Counter(), Counter(), sha256()
    last_key = None
    for index, member in enumerate(members[::2]):
        allowed_dates = set(dates[index * 8:(index + 1) * 8])
        found_dates = set()
        with gzip.open(member["path"], "rt", encoding="utf-8") as stream:
            for line in stream:
                row = json.loads(line)
                key = tuple(original.result_key(row))
                assert key[0] in allowed_dates and (last_key is None or last_key < key)
                assert row["component"] == "raw"
                found_dates.add(key[0])
                states[row["state"]] += 1
                last_key = key
                digest.update(original.wire(list(key)) + b"\n")
                for field in ("actual_available_at", "actual_published_at", "actual_ingested_at"):
                    actual_clocks[field] += row.get(field) is not None
                if key in samples:
                    assert tuple(row[f] for f in ("state", "raw", "exact")) == tuple(
                        samples[key][f] for f in ("state", "raw", "exact"))
        assert found_dates == allowed_dates
    assert states == {"HELD": sum(states.values())} and all(value == 0 for value in actual_clocks.values())

    original_pin, original_doc = original.pin, original.doc
    absent_commit = OUTPUT / "RESULT_READY.json"
    virtual = {"path": str(absent_commit), "bytes": -1, "sha256": "ISOLATED_VIRTUAL_PREFIX_METADATA_ONLY"}
    ready = dict(request=job["request"], effects=False, sources=26, origin=capsule["origin"],
                 keys=sum(states.values()), states=dict(states), key_sha256=digest.hexdigest(), files=members)
    source = source_function((PIPE / "check.py").read_text())
    code, extra = partial_checker(source, selected)
    namespace = vars(original) | extra | {
        "pin": lambda path: virtual if path == absent_commit else original_pin(path),
        "doc": lambda ref: ready if ref == virtual else original_doc(ref),
        "STREAM_TRACE": lambda ref, cap: stream_trace(ref, cap, original.read),
    }
    exec(code, namespace)
    receipt = namespace["compare"](job["request"], job["gold"], OUTPUT, target)
    report = referenced(receipt)
    assert report["status"] == "PARTIAL_ORIGINAL_ASSERTIONS_PASSED_NOT_FULL_SCOPE" and not report["complete"]
    assert report["independent_samples"] == len(samples) and report["differences"] == 0
    assert report["full_keys"] == ready["keys"] and report["states"] == ready["states"]

    with read_array(refs["reference_mask"]) as reference:
        counts = {day: int(np.count_nonzero(row == 2))
                  for day, row in zip(reference["dates"].tolist(), reference["state"], strict=True)}
    reference_counts = [counts[day] for day in dates[:48]]
    return dict(comparison=receipt, key_sha256=ready["key_sha256"], keys=ready["keys"],
                states=ready["states"], fixed_state_samples=len(samples),
                fixed_finite_samples=sum(x["state"] == "FINITE" for x in samples.values()),
                output_dates=dates[:48], actual_clock_present_counts=dict(actual_clocks),
                reference_unknowns_at_output_dates=dict(zip(dates[:48], reference_counts, strict=True)),
                reference_unknowns_across_all_nodes=dict(dates=len(counts), min=min(counts.values()),
                                                         max=max(counts.values()), complete=sum(n == 0 for n in counts.values())))


def main(target):
    target = target.resolve()
    assert target.parent == HERE and not target.exists()
    official, _ = reconcile(S.snapshot(OFFICIAL))
    axis = official[AXIS]
    assert TASK not in axis["accepted_scopes"]
    old = source_status()
    queue = pin(LANE / "QUEUE.json")
    job, = (row for row in referenced(queue)["jobs"] if row["bucket"] == 12)
    request, gold, capsule, adoption, sample_plan = (
        referenced(job[key]) for key in ("request", "gold", "capsule", "independent_witness", "sample_plan"))
    assert gold["scope"] == sample_plan["scope"] == request["scope"]
    assert gold["request"] == capsule["request"] == job["request"] and capsule["origin"] == "REAL"
    assert adoption["shared_input"] == job["capsule"] and adoption["independent_expectation"] == job["gold"]
    assert adoption["samples"] == gold["sample_count"] == sample_plan["sample_count"] == 312
    assert len({tuple(row["key"]) for row in gold["values"]}) == 312 and gold["finite_arithmetic_cases"] == 0
    assert {tuple(row["key"]) for row in sample_plan["samples"]} == {tuple(row["key"]) for row in gold["values"]}
    for ref in job["native_exits"].values():
        assert referenced(ref)["native_exit"] == 0
    members = pair_paths()
    assert sorted(OUTPUT.iterdir()) == sorted(members) and all(path.resolve() == path for path in members)
    hashes = [pin(path) for path in members]
    assert sum(ref["bytes"] for ref in hashes) < 32 << 20

    code = [pin(path) for path in (PIPE / "check.py", V6 / "adapter.py", STREAM / "check_entry.py",
                                   STREAM / "stream_trace.py", PRIOR)]
    controls = [request["input"][key] for key in ("calendar", "output_mask", "reference_mask", "node_proofs")]
    allowed_data = {ref["path"] for ref in [job["request"], job["gold"], *hashes, *controls]}
    locked_path = str(HERE.parents[1] / "v12-heavy.lock")
    data_reads = Counter()
    strict_read = True

    def audit(event, args):
        if event != "open" or not isinstance(args[0], (str, bytes)):
            return
        path, _, flags = args
        exact = os.path.abspath(os.fsdecode(path))
        if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
            if not Path(exact).is_relative_to(target):
                raise PermissionError("WRITE_OUTSIDE_ISOLATED_REPORT")
        elif exact == locked_path:
            raise PermissionError("NO_SHARED_LOCK_OPEN")
        elif strict_read and Path(exact).is_relative_to(FACTOR):
            if exact in allowed_data:
                data_reads[exact] += 1
            elif Path(exact).suffix not in (".py", ".pyc"):
                raise PermissionError("READ_OUTSIDE_EXACT_PREFIX_AND_QUALIFICATION_INPUTS: " + exact)

    target.mkdir()
    sys.addaudithook(audit)
    details = compare_prefix(job, request, gold, capsule, hashes, target / "PARTIAL_CHECK.json")
    assert [pin(path) for path in members] == hashes
    strict_read = False
    assert source_status() == old
    assert reconcile(S.snapshot(OFFICIAL))[0][AXIS] == axis
    result = dict(status="ORIGINAL_FIXED_PREFIX_COMPARISON_PASSED_ORIGINAL_COMPUTE_EXIT_UNKNOWN",
                  at=datetime.now().astimezone().isoformat(), pid=os.getpid(), task=TASK, offsets=OFFSETS,
                  frozen_queue=queue, request=job["request"], root_adoption=job["independent_witness"],
                  gold=job["gold"], prepared_capsule_metadata=job["capsule"], sample_plan=job["sample_plan"],
                  input_controls=controls, code=code, original_launch=pin(NATIVE / "compute.launch.json"),
                  original_log=pin(NATIVE / "compute.log"), original_compute_exit=None, native_output_members=hashes,
                  old_exact_owner_live=False, old_open_descriptors_before_or_after=[], full_bucket_year=False,
                  remaining_offsets=list(range(48, 252, 8)), frozen_full_year_keys=job["keys"],
                  precise_data_reads=dict(data_reads), raw_quote_or_prepared_price_body_opens=0,
                  shared_lock_opens=0, peak_rss_native_units=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                  price_platform_clock_proven=False, formal_credit=0, **details)
    write(target / "PREFIX_READBACK.json", result)
    print(json.dumps(dict(result=pin(target / "PREFIX_READBACK.json"), keys=details["keys"],
                          fixed_state_samples=details["fixed_state_samples"],
                          comparison=details["comparison"], actual_clock_present_counts=details["actual_clock_present_counts"]),
                     ensure_ascii=False))


if __name__ == "__main__":
    assert len(sys.argv) == 2 and Path(sys.argv[1]).is_absolute()
    main(Path(sys.argv[1]))
