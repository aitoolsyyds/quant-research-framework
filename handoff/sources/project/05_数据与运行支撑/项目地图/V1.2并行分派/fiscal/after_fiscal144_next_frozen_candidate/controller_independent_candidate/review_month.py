"""Read original D111 task 56 commits with the frozen per-month comparator."""

from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import resource
import sys
from time import monotonic
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
ATTEMPT = HERE.parent / "managed_candidate/attempt-001"
RUN = ATTEMPT / "run-001"
OUTPUT = RUN / "output"
SCOPE = "fiscal162.202201.202202"
KEYS = {"202201": 526_176, "202202": 530_550}
SAMPLES = 2_916
PARENT_PID, COMPUTE_PID = 31366, 31394
STAGE_SHA = "4ca7723221fd739f8ad11761850f24eaee9cfbaee4bf411f5c32db020d0ed333"
ORDER_SHA = "88c5d5bc29354496e7dfbece943dd41e37d79548bbd863c21c0dc9c553c7b9d6"


def read(path, expected=None):
    assert path.resolve() == path
    raw = path.read_bytes()
    ref = {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}
    assert expected is None or expected in (ref, ref["sha256"]), path
    return ref, raw


def doc(path, expected=None):
    ref, raw = read(path, expected)
    return ref, json.loads(raw)


def bound(ref):
    return read(Path(ref["path"]), ref)[1]


def custody():
    launch_ref, launch = doc(ATTEMPT / "controller_launch/LAUNCH.json")
    stage_ref, stage = doc(ATTEMPT / "STAGING.json", STAGE_SHA)
    order_ref, order = doc(ATTEMPT / "CONTROLLER_ORDER.json", ORDER_SHA)
    admission_ref, admission = doc(RUN / "admission.json")
    compute_launch_ref, compute_launch = doc(RUN / "compute.launch.json")
    identity_ref, identity = doc(RUN / "compute.identity.json")
    attempt_ref, attempt = doc(OUTPUT / "attempt.json")
    managed = ATTEMPT.parent / "managed_v2.py"
    assert stage["implementation"]["path"] == str(managed)
    bound(stage["implementation"])
    assert launch["scope"] == order["scope"] == stage["scope"] == SCOPE
    assert stage["periods"] == list(KEYS) and stage["expected_samples"] == 2 * SAMPLES
    assert {p: data["keys"] for p, data in stage["calendar"].items()} == KEYS
    assert launch["source"] == "ACTUAL_CHILD_LAUNCH" and order["status"] == "RELEASED_FOR_THIS_SCOPE"
    assert order["schema"] == "WAVE35_FISCAL_CONTROLLER_ORDER_V1"
    assert launch["staged"] == admission["staged"] == stage_ref and launch["order"] == order_ref
    assert admission["predecessors"]["controller_order_receipt"] == order_ref
    assert admission["code"] == stage["implementation"]
    assert launch["pid"] == identity["ppid"] == admission["pid"] == PARENT_PID
    assert compute_launch["pid"] == identity["pid"] == attempt["pid"] == COMPUTE_PID
    assert compute_launch["observed_process_identity"] == [COMPUTE_PID, identity["start_identity"]]
    assert launch["identity"] == admission["parent_identity"]
    assert launch["argv"][1:] == ["-I", "-B", "-u", str(managed), "run", STAGE_SHA, ORDER_SHA]
    assert compute_launch["argv"][1:7] == ["-I", "-B", "-u", str(managed), "child", "compute"]
    assert compute_launch["argv"][7].isdigit() and compute_launch["argv"][8:] == [STAGE_SHA]
    assert identity["staged_sha256"] == STAGE_SHA and attempt["origin"] == "REAL"
    assert attempt["plan"] == attempt["release"] == stage["policy"]
    lock = stage["shared_lock"]
    for evidence, device, inode in [(admission, "lock_device", "lock_inode"),
                                     (identity, "inherited_lock_device", "inherited_lock_inode")]:
        assert (evidence[device], evidence[inode]) == (lock["device"], lock["inode"])
    return stage, {"launch": launch_ref, "stage": stage_ref, "order": order_ref, "admission": admission_ref,
                   "compute_launch": compute_launch_ref, "compute_identity": identity_ref,
                   "attempt": attempt_ref}


def audit_sources(stage, period, mode):
    prepared = {item["path"] for item in stage["prepared_manifest"]}
    lock = stage["shared_lock"]["path"]
    oracles = {item["expected_rows"]["path"] for item in stage["expected"].values()}
    permitted_oracle = stage["expected"][period]["expected_rows"]["path"] if mode == "compare" else None
    oracle_root = Path(next(iter(oracles))).parent
    assert len(prepared) == 709 and all(Path(p).parent == oracle_root for p in oracles)
    oracle_files = set()

    def audit(event, args):
        if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
            return
        path = Path(os.path.abspath(os.fsdecode(args[0])))
        name = str(path)
        neutral = args[2] if isinstance(args[2], int) else 0
        if neutral & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            assert path.is_relative_to(HERE), ("INDEPENDENT_WRITE_OUTSIDE_CANDIDATE", name)
        assert name not in prepared and name != lock and "研究数据" not in path.parts
        assert not any(part.startswith(("D74", "D_D74")) for part in path.parts)
        if path.is_relative_to(oracle_root):
            assert name == permitted_oracle
            oracle_files.add(name)
        if path.suffix == ".parquet":
            assert mode == "compare" and path.is_relative_to(OUTPUT / f"period={period}"), name

    sys.addaudithook(audit)
    return oracle_files


def partition(stage, period, folder, expected=None):
    ref, body = doc(folder / "commit.json", expected)
    bucket = int(folder.name.removeprefix("bucket="))
    axis = stage["calendar"][period]
    assert folder == OUTPUT / f"period={period}" / f"bucket={bucket:02d}"
    expected_keys = axis["keys_by_bucket"].get(str(bucket), axis["keys_by_bucket"].get(f"{bucket:02d}"))
    assert (body["period"], body["decision_at"], body["bucket"], body["keys"]) == (
        period, axis["decision_at"], bucket, expected_keys)
    assert body["status"] == "COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED" and body["origin"] == "REAL"
    assert sum(body["states"].values()) == body["keys"] and 0 <= body["samples"] <= body["keys"]
    assert len(body["files"]) == 7
    for name, payload in body["files"].items():
        p = folder / f"{name}.parquet"
        assert payload["path"] == str(p) and p.resolve() == p
        assert p.stat().st_size == payload["bytes"] and len(payload["sha256"]) == 64
    return ref, body


def prefix(stage, period):
    base = OUTPUT / f"period={period}"
    folders = sorted(p for p in base.glob("bucket=*")
                     if re.fullmatch(r"bucket=[0-9]{2}", p.name) and (p / "commit.json").is_file())
    blocks = [partition(stage, period, folder) for folder in folders]
    assert [body["bucket"] for _, body in blocks] == list(range(len(blocks)))
    return dict(status="ORIGINAL_COMMITTED_PREFIX_METADATA_ONLY", observed_buckets=len(blocks),
                observed_keys=sum(b["keys"] for _, b in blocks),
                observed_sample_keys_metadata_only=sum(b["samples"] for _, b in blocks),
                first_commit=blocks[0][0] if blocks else None, last_commit=blocks[-1][0] if blocks else None,
                aggregate_commit_present=(OUTPUT / f"commit_{period}.json").is_file())


def comparison_inputs(stage, period):
    import pyarrow as pa
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    for field in ("independent_adapter", "wrapper", "comparator"):
        bound(stage[field])
    adapter = Path(stage["independent_adapter"]["path"])
    wrapper = Path(stage["wrapper"]["path"])
    sys.path[:0] = [str(adapter.parent), str(wrapper.parent)]
    import check_fiscal
    import versioned

    assert Path(check_fiscal.__file__).resolve() == adapter
    assert Path(versioned.__file__).resolve() == wrapper
    policy = stage["policy"]
    _, config = check_fiscal.config(Path(policy["path"]), policy["sha256"])
    *_, plan = versioned.install()(config, stage["periods"], execution=True)
    month_plan = plan["calculation_plan"]["months"][period]
    frozen = plan["independent_ready"][period]
    expected = stage["expected"][period]
    ready = json.loads(bound(frozen))["months"][period]
    assert frozen == expected["ready"] and ready["expected_rows"] == expected["expected_rows"]
    assert ready["expected_key_sha256"] == expected["frozen_key_sha256"] and ready["keys"] == SAMPLES
    assert month_plan["total_keys"] == KEYS[period]
    assert month_plan["decision_at"] == stage["calendar"][period]["decision_at"]
    return check_fiscal.compare_month, check_fiscal.comparator(config), month_plan, frozen


def compare(stage, period):
    path = OUTPUT / f"commit_{period}.json"
    month_ref, month = doc(path)
    assert month["keys"] == KEYS[period] and month["new_buckets"] == 64 and month["retained_buckets"] == 0
    commits = {}
    digests = []
    for row in month["buckets"]:
        bucket = row["bucket"]
        folder = OUTPUT / f"period={period}" / f"bucket={bucket:02d}"
        pin, item = partition(stage, period, folder, row["commit"])
        assert row["keys"] == item["keys"] and row["sample_keys"] == item["samples"]
        assert row["typed_rows_sha256"] == item["typed_rows_sha256"]
        commits[bucket] = pin
        digests.append(item["typed_rows_sha256"])
    assert list(commits) == list(range(64))
    assert sum(row["keys"] for row in month["buckets"]) == KEYS[period]
    assert sum(row["sample_keys"] for row in month["buckets"]) == SAMPLES
    assert sha256(json.dumps(digests, separators=(",", ":")).encode()).hexdigest() == month[
        "ordered_bucket_digests_sha256"]

    compare_month, kernel, month_plan, frozen = comparison_inputs(stage, period)
    result = compare_month(kernel, period, OUTPUT / f"period={period}", month_plan, frozen, commits)
    assert doc(path)[0] == month_ref
    assert result["keys"] == KEYS[period] and result["independent_cases"] == SAMPLES
    assert result["difference_count"] == 0 and (result["sources"], result["natives"]) == (
        162, KEYS[period] // 162)
    assert result["states"] == month["states"]
    rss_bytes = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)
    assert rss_bytes < 2 << 30
    return {"status": "PASS_WAVE35_INDEPENDENT_MONTH_READBACK", "month_commit": month_ref,
            "result": result, "peak_rss_bytes": rss_bytes,
            "frozen_expected_rows": stage["expected"][period]["expected_rows"]}


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__
    assert len(sys.argv) in (2, 3) and sys.argv[1] in KEYS
    period = sys.argv[1]
    mode = "compare" if len(sys.argv) == 2 else sys.argv[2].removeprefix("--")
    assert mode in ("compare", "prefix", "bind")
    stage, evidence = custody()
    files = audit_sources(stage, period, mode)
    zone = ZoneInfo("Australia/Melbourne")
    started = datetime.now(zone)
    begin = monotonic()
    if mode == "prefix":
        computation = prefix(stage, period)
    elif mode == "bind":
        _, _, month_plan, frozen = comparison_inputs(stage, period)
        computation = dict(status="ORIGINAL_MONTH_COMPARATOR_BOUND_METADATA_ONLY", ready=frozen,
                           keys=month_plan["total_keys"], decision_at=month_plan["decision_at"],
                           prespecified_samples=SAMPLES)
        assert not files
    else:
        assert os.nice(0) >= 15, "USE_NICE_15_FOR_INDEPENDENT_READ"
        if not (OUTPUT / f"commit_{period}.json").is_file():
            print(json.dumps({"status": "WAIT_MONTH_COMMIT", "scope": SCOPE, "period": period}))
            return 75
        computation = compare(stage, period)
        assert files == {stage["expected"][period]["expected_rows"]["path"]}
    at = datetime.now(zone)
    report = computation | {"at": at.isoformat(), "started_at": started.isoformat(),
                            "elapsed_seconds": round(monotonic() - begin, 3),
                            "scope": SCOPE, "period": period, "custody": evidence,
                            "opened_oracle_bodies": sorted(files), "formal_pair_b_or_post": False,
                            "formal_books_written": False, "production_lock_opened": False}
    name = {"compare": "INDEPENDENT", "prefix": "PREFIX", "bind": "BIND"}[mode]
    receipt = HERE / f"{name}_{period}_{at:%H%M%S_%f}.json"
    with receipt.open("x", encoding="utf-8") as stream:
        json.dump(report, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    assert doc(receipt)[1] == report
    print(json.dumps({"receipt": str(receipt), **computation}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
