"""Read the genuine failed first pass and independently verify the distinct retry."""
from argparse import ArgumentParser
from hashlib import file_digest
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
RETRY = HERE.parent
FIRST = RETRY.parent / "recursive77_fresh_eleven_candidate"
RECOVERY = RETRY.parent / "recursive77_existing_endpoint_audit/verify_resumed_bucket.py"
sys.path.insert(0, str(FIRST))
import audit
import fresh_review
import managed as first
from custody import need, ordered

SCOPE = "PRICE77_RESUME_CACHED_28_31_A_ONLY_V1"
OWNER = "REF_REDACTED"
BUCKETS = (28, 31)
RUN1_FILES = {"window.parquet", "window_manifest.json", "phase0_oracles.json",
              "read_ledger.jsonl", "cache_receipt.json", "started.json"}
NO_READS = {"mode": "OWN_WINDOW_ONLY", "body_opens": 0, "bytes": 0}
EXPECTED = {28: (34, 3638, 11), 31: (43, 4601, 10)}
OLD_STAGE_SHA = "3e542ee0c4edf5550eb7c835e905057466409163ccd42c0e8c49cdc94ac07b68"
OLD_ORDER_SHA = "70860d4c619eb39862903b596104bbd07effc1d713bbb912a7530e392913aa38"
OLD_WAIT_SHA = "0211afdcf18e5754a941bd80b0e0443f02db39d2e09d6b188195470d4d2d67a0"
OLD_WINDOW_SHAS = {
    28: {"phase0_oracles.json": "252c26458845b0ee35a8d39f1e75f8cdfdf9d2a9784eb8d3a0c3a3931732be23",
         "window.parquet": "648401e66b61968454e11d95feae0881508a0f656cf989cf491b939bf0db7f9b",
         "window_manifest.json": "5e0ee5a4f6f4176522deb26f1af8b055ecd04a5691dbc6a8e278b7ad9f05d456"},
    31: {"phase0_oracles.json": "3f8bae297e2347078ef1248f539c55cf612d01d7007d584a2d8bb520ce4f8df9",
         "window.parquet": "90908c02432a3b07f333a42b6e97d58590d59467a437a26b0d9f67fdded244d6",
         "window_manifest.json": "9306804954ca4666ed63fc747cd16aeb7442ec629177fdacbb31a634015e1456"},
}


def fingerprint(path):
    need(path.resolve() == path and path.is_file() and not path.name.endswith(".lock"),
         "PRICE77_B_CANONICAL_NONLOCK_FILE_REQUIRED:" + str(path))
    with path.open("rb") as handle:
        stat = os.fstat(handle.fileno())
        digest = file_digest(handle, "sha256").hexdigest()
        after = os.fstat(handle.fileno())
    needs_stat = ("st_dev", "st_ino", "st_size", "st_mtime_ns")
    need(all(getattr(stat, key) == getattr(after, key) for key in needs_stat), "PRICE77_B_CONCURRENT_MUTATION")
    return {"path": str(path), "bytes": stat.st_size, "sha256": digest}


def body_pin(ref):
    return {k: ref[k] for k in ("bytes", "sha256")}


def document(path, expected=None):
    ref, raw = audit.control(path, expected)
    return json.loads(raw), ref


def failed_first_pass():
    stage, stage_ref = first.read_stage(OLD_STAGE_SHA)
    order, order_ref = first.read_order(OLD_ORDER_SHA)
    parent_ref, parent = first.checked_actual_parent(stage_ref, order_ref)
    lease, lease_ref = document(first.BOARD / "LEASE.json")
    need(parent_ref["sha256"] == OLD_WAIT_SHA and type(parent["native_exit"]) is int and parent["native_exit"] == 2
         and lease["pid"] == parent["pid"] and lease["stage"] == stage_ref and lease["order"] == order_ref
         and lease["same_inode"] == order["same_inode"], "PRICE77_B_OLD_PARENT_NOT_REAL_FAILED_OWNER")
    first.check_order(order, stage, stage_ref, lease["at"])
    scope_ref = stage["input"]["approved_sources"]["c96_scope_and_readplan"]
    plan, _ = document(Path(scope_ref["path"]), scope_ref)
    result = {"old_order": order_ref, "old_parent_wait": parent_ref, "old_lease": lease_ref,
              "same_inode": lease["same_inode"], "original_scope_reference": scope_ref, "buckets": {}}
    for bucket in BUCKETS:
        folder = first.BUCKETS / f"bucket_{bucket:02d}"
        board = first.BOARD / folder.name
        wait, wait_ref = document(board / "WAIT.json")
        launch, _ = document(board / "LAUNCH.json", wait["launch"])
        identity, id_ref = document(board / "IDENTITY.json")
        opens, opens_ref = document(board / "BODY_OPEN_AUDIT.json")
        failed, failed_ref = document(folder / "run1_failure.json")
        need(wait["source"] == "OWN_SUBPROCESS_WAIT" and type(wait["native_exit"]) is int
             and wait["native_exit"] == opens["expected_exit"] == 2 and wait["scope"] == launch["scope"] == identity["scope"] == bucket
             and wait["pid"] == launch["pid"] == identity["pid"] == failed["pid"]
             and launch["parent_pid"] == identity["parent_pid"] == parent["pid"]
             and identity["same_inode"] == lease["same_inode"] and identity["stage"] == stage_ref and identity["order"] == order_ref
             and opens["bucket"] == failed["bucket"] == bucket
             and opens["raw_vendor_body_opens"] == 0 and failed["resume"] is False
             and failed["authority"] == order_ref["sha256"]
             and "PRICE77_FIRST_PASS_UNAPPROVED_ORIGINAL_DATA_BODY" in failed["error"]
             and "C_有限窗口135共享上下文_v39" in failed["traceback"]
             and not (folder / "bucket_commit.json").exists() and not (folder / "checkpoint_recovery").exists(),
             "PRICE77_B_OLD_CHILD_FAILURE_OR_ORIGINAL_C39_SCOPE_DRIFT")
        ordered(lease["at"], launch["at"], identity["at"], wait["at"], parent["at"])
        need(fingerprint(board / "native.log") == wait["stdout"], "PRICE77_B_OLD_NATIVE_LOG_DRIFT")
        own = folder / "run1"
        need({f.name for f in own.iterdir()} == RUN1_FILES, "PRICE77_B_OLD_WINDOW_OWNER_WRONG_FILES")
        files = {name: fingerprint(own / name) for name in sorted(RUN1_FILES)}
        need(all(files[name]["sha256"] == sha for name, sha in OLD_WINDOW_SHAS[bucket].items()),
             "PRICE77_B_ORIGINAL_WINDOW_OR_PHASE0_PIN_CHANGED")
        manifest, _ = document(own / "window_manifest.json", files["window_manifest.json"])
        oracle, _ = document(own / "phase0_oracles.json", files["phase0_oracles.json"])
        cache, _ = document(own / "cache_receipt.json", files["cache_receipt.json"])
        started, _ = document(own / "started.json", files["started.json"])
        entries = [json.loads(line) for line in (own / "read_ledger.jsonl").read_bytes().splitlines()]
        scope, = [r for r in stage["input"]["buckets"] if r["bucket"] == bucket]
        expect, = [r for r in plan["buckets"] if r["bucket"] == bucket]
        pins = [r["frozen_body_reference"] for r in scope["d74"]["prepared_parts"]]
        ids = [r["native"] for r in expect["targets"]]
        natives, keys, n_parts = EXPECTED[bucket]
        need(len(ids) == scope["target_natives"] == natives and keys == scope["keys"] == expect["expected_keys"] == 107 * natives
             and len(pins) == n_parts and len({p["path"] for p in pins}) == n_parts
             and entries == [dict(ref, event=state) for ref in pins for state in ("STARTED", "RETURNED")]
             and opens["data_bodies"] == sorted(p["path"] for p in pins)
             and cache == {"mode": "PREPARED_WINDOW_ONE_PASS", "body_opens": n_parts, "bytes": sum(r["bytes"] for r in pins)}
             and manifest["binding"]["cache_inputs"] == pins and manifest["binding"]["authority"] == order_ref["sha256"]
             and manifest["binding"]["native_ids"] == [r["native"] for r in manifest["natives"]] == ids
             and manifest["binding"]["calendar"] == plan["date_axis"]["calendar_pin"]
             and manifest["binding"]["day"] == plan["date_axis"]["observation"]
             and manifest["binding"]["score"] == plan["date_axis"]["signal_at"]
             and manifest["parquet"] == oracle["window"] == body_pin(files["window.parquet"])
             and [r["native"] for r in oracle["refs"]] == ids
             and started["pid"] == wait["pid"] and started["release"] == order_ref["sha256"] and started["resume"] is False,
             "PRICE77_B_OLD_D74_RECEIPTS_OR_PERSISTED_WINDOW_OR_ORACLE_DRIFT")
        result["buckets"][str(bucket)] = {"owner": str(folder), "files": files, "failed": failed_ref,
                                           "native_wait": wait_ref, "identity": id_ref, "body_open_audit": opens_ref,
                                           "window_body": manifest["parquet"], "natives": ids, "keys": keys,
                                           "frozen_key_sha256": scope["frozen_key_sha256"], "old_d74_receipts": pins,
                                           "old_raw_vendor_opens": opens["raw_vendor_body_opens"]}
    return result, plan


def initial_retry_check(attempt):
    board = attempt / "controller_launch"
    if not (board / "WAIT.json").is_file():
        raise ValueError("PRICE77_RETRY_WAIT_GENUINE_A_ONLY_PARENT")
    return board


def retry_parent(old, root=RETRY):
    attempt = root / "fresh-002"
    board = initial_retry_check(attempt)
    wait, wait_ref = document(board / "WAIT.json")
    launch, launch_ref = document(board / "LAUNCH.json", wait["launch"])
    lease, lease_ref = document(board / "LEASE.json")
    stage, stage_ref = document(root / "STAGING.json", launch["stage"])
    order, order_ref = document(root / "CONTROLLER_ORDER.json", launch["order"])
    handoff, handoff_ref = document(board / "WINDOW_HANDOFF.json", wait["window_handoff"])
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and wait["scope"] == launch["scope"] == handoff["scope"] == SCOPE
         and type(wait["native_exit"]) is int and wait["native_exit"] == 0
         and wait["pid"] == launch["pid"] == lease["pid"] and lease["identity"] == launch["identity"]
         and first.process_identity(wait["pid"]) != tuple(launch["identity"])
         and launch["old_order"] == lease["old_order"] == handoff["old_order"] == old["old_order"]
         and handoff["old_parent_wait"] == old["old_parent_wait"]
         and lease["stage"] == stage_ref and lease["order"] == order_ref and order["stage"] == stage_ref
         and launch["identity"][0] == launch["pid"]
         and order["schema"] == SCOPE and order["issuer_chat"] == OWNER and order["status"] == "RELEASED_FOR_THIS_SCOPE"
         and stage["scope"] == SCOPE and stage["entry"] == order["entry"] == fingerprint(root / "retry.py")
         and order["old_order"] == stage["original"]["old_order"] == old["old_order"]
         and order["failed_parent_wait"] == stage["original"]["old_parent_wait"] == old["old_parent_wait"]
         and order["new_owner"] == stage["production_output"] == str(attempt / "buckets")
         and order["buckets"] == list(BUCKETS) and order["D74_body_reads_allowed"] is False
         and order["raw_vendor_body_reads_allowed"] is False and stage["policy"]["formal_write"] is False
         and order["same_inode"] == lease["same_inode"] == old["same_inode"]
         and lease["window_handoff"] == handoff_ref and launch["argv"][-2:] == [stage_ref["sha256"], order_ref["sha256"]]
         and launch["argv"][2:4] == [str(root / "retry.py"), "run"]
         and wait["stdout"] == fingerprint(board / "native.stdout") and wait["stderr"] == fingerprint(board / "native.stderr"),
         "PRICE77_B_RETRY_PARENT_OR_WINDOW_HANDOFF_NOT_BOUND")
    ordered(launch["at"], lease["at"], wait["at"])
    prior, _ = document(Path(old["old_parent_wait"]["path"]), old["old_parent_wait"])
    start, at, end = map(first.custody.iso, (order["start_at"], lease["at"], order["end_at"]))
    need(first.custody.iso(prior["at"]) <= start <= at < end and end - start <= first.WINDOW,
         "PRICE77_B_RETRY_LEASE_OUTSIDE_SIGNED_WINDOW")
    need([r["bucket"] for r in handoff["rows"]] == list(BUCKETS), "PRICE77_B_RETRY_HANDOFF_SCOPE")
    return {"attempt": attempt, "board": board, "wait": wait, "wait_ref": wait_ref, "launch_ref": launch_ref,
            "lease": lease, "lease_ref": lease_ref, "stage": stage_ref, "order": order_ref,
            "handoff": handoff, "handoff_ref": handoff_ref,
            "runtime_libs": {r["pin"]["path"]: r["pin"] for r in stage["runtime"]["libraries"]}}


def read_new_window(row, old, place):
    own = place / "run1"
    need(row["old_owner"] == old["owner"] and row["new_owner"] == str(place)
         and {f.name for f in own.iterdir()} == RUN1_FILES
         and len(row["files"]) == len(RUN1_FILES) and {r["name"] for r in row["files"]} == RUN1_FILES,
         "PRICE77_B_RETRY_WINDOW_WRONG_OWNER_OR_MEMBER_SET")
    for ref in row["files"]:
        original = old["files"][ref["name"]]
        need(ref["old"] == original and ref["new"] == fingerprint(own / ref["name"])
             and body_pin(ref["new"]) == body_pin(original)
             and not (own / ref["name"]).samefile(Path(original["path"])), "PRICE77_B_WINDOW_COPY_NOT_EQUAL_TO_FIRST_BYTES")
    return own / "window.parquet"


def retry_bucket(bucket, parent, old):
    place = parent["attempt"] / "buckets" / f"bucket_{bucket:02d}"
    row, = [r for r in parent["handoff"]["rows"] if r["bucket"] == bucket]
    old_bucket = old["buckets"][str(bucket)]
    window = read_new_window(row, old_bucket, place)
    board = parent["board"] / place.name
    wait, wait_ref = document(board / "WAIT.json")
    launch, _ = document(board / "LAUNCH.json", wait["launch"])
    identity, id_ref = document(board / "IDENTITY.json")
    opens, opens_ref = document(board / "BODY_OPEN_AUDIT.json")
    need(wait["source"] == "OWN_SUBPROCESS_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and type(wait["native_exit"]) is int and wait["native_exit"] == 0
         and wait["scope"] == launch["scope"] == identity["scope"] == opens["bucket"] == bucket
         and wait["pid"] == launch["pid"] == identity["pid"]
         and launch["identity"][0] == launch["pid"]
         and first.process_identity(wait["pid"]) != tuple(launch["identity"])
         and identity["parent_pid"] == launch["parent_pid"] == parent["wait"]["pid"]
         and identity["stage"] == parent["stage"] and identity["order"] == parent["order"]
         and launch["argv"][-2:] == [parent["stage"]["sha256"], parent["order"]["sha256"]]
         and launch["argv"][2:5] == [str(parent["attempt"].parent / "retry.py"), "child", str(bucket)]
         and identity["old_order"] == old["old_order"]
         and identity["same_inode"] == parent["lease"]["same_inode"] == old["same_inode"]
         and identity["window_handoff"] == opens["window_handoff"] == parent["handoff_ref"]
         and fingerprint(board / "native.log") == wait["stdout"]
         and opens["cached_window_opened"] == str(window) and opens["expected_exit"] == 0
         and type(opens["cached_window_open_count"]) is int and opens["cached_window_open_count"] == 1
         and type(opens["copied_oracle_open_count"]) is int and opens["copied_oracle_open_count"] == 1
         and opens["denied_input_attempts"] == []
         and len({ref["path"] for ref in opens["public_libraries"]}) == len(opens["public_libraries"])
         and all(parent["runtime_libs"].get(ref["path"]) == ref for ref in opens["public_libraries"])
         and type(opens["D74_body_opens"]) is int and type(opens["raw_vendor_body_opens"]) is int
         and opens["D74_body_opens"] == opens["raw_vendor_body_opens"] == 0,
         "PRICE77_B_RETRY_CHILD_NOT_REAL_ZERO_WAIT_OR_EXACT_READONLY_CACHE")
    ordered(parent["lease"]["at"], launch["at"], identity["at"], wait["at"], parent["wait"]["at"])
    output = place / "checkpoint_recovery"
    commit, commit_ref = document(place / "bucket_commit.json")
    result, result_ref = document(output / "result.json")
    ids = set(old_bucket["natives"])
    expected_members = {"started.json", "cache_receipt.json", "phase0_oracles.json", "result.json"} | {f"{n}.jsonl.gz" for n in ids}
    need(commit["bucket"] == bucket and commit["status"] == "COMPLETE_MATCH"
         and commit["authority"] == old["old_order"]["sha256"] and commit["output_dir"] == str(output)
         and set(commit["members"]) == {p.name for p in output.iterdir()} == expected_members
         and commit["keys"] == result["keys"] == old_bucket["keys"] == 107 * len(ids)
         and result["native_count"] == len(ids) and result["components"] == 107 and result["source_count"] == 77
         and result["key_sha256"] == old_bucket["frozen_key_sha256"] and result["pid"] == wait["pid"]
         and body_pin(result_ref) == commit["result"] == commit["members"]["result.json"]
         and result["parent_cache"] == NO_READS and result["window"] == old_bucket["window_body"]
         and result["original_source_reads"] == result["effect_calls"] == 0 and result["differences"] == []
         and sum(result["comparisons"].values()) == 2 * len(ids)
         and {r["native"] for r in result["outputs"]} == ids and len(result["outputs"]) == len(ids)
         and all(r["keys"] == 107 and r["path"] == str(output / f'{r["native"]}.jsonl.gz')
                 and body_pin(r) == commit["members"][f'{r["native"]}.jsonl.gz'] for r in result["outputs"]),
         "PRICE77_B_RETRY_PRODUCT_SCOPE_OR_CACHE_RECEIPT_MISMATCH")
    phase = fingerprint(output / "phase0_oracles.json")
    cache, _ = document(output / "cache_receipt.json")
    started, _ = document(output / "started.json")
    need(phase == result["phase0"] and body_pin(phase) == body_pin(old_bucket["files"]["phase0_oracles.json"])
         and cache == NO_READS and started["pid"] == wait["pid"] and started["resume"] is True
         and started["release"] == old["old_order"]["sha256"], "PRICE77_B_RETRY_EVIDENCE_TO_PRODUCT_MISMATCH")
    return {"output": output, "window": window, "commit": commit, "commit_ref": commit_ref,
            "result": result_ref, "wait": wait_ref, "identity": id_ref, "body_open_audit": opens_ref, "ids": ids}


def original_oracle_code():
    loader = spec_from_file_location("_price77_previous_resume_checker", RECOVERY)
    previous = module_from_spec(loader)
    loader.loader.exec_module(previous)
    need(previous.ORIGINAL == fresh_review.CHECK and previous.ORIGINAL_DIGEST == fresh_review.CHECK_SHA,
         "PRICE77_B_INDEPENDENT_CHECKER_VERSIONS_DIFFER")
    ref, raw = audit.control(fresh_review.CHECK, fresh_review.CHECK_SHA)
    source = raw.decode()
    imports = source[:source.index("r=Path.cwd()")]
    logic = source[source.index("for name,pin in m['members'].items():"):source.index("with receipt_path.open('x')")]
    for original, retry in (("p/'run1'/name", "output/name"), ("p/'run1/result.json'", "output/'result.json'"),
                            ("p/'run1/window.parquet'", "window")):
        need(logic.count(original) == 1, "PRICE77_RETRY_ORIGINAL_CHECKER_PATH_SEAM")
        logic = logic.replace(original, retry)
    return ref, compile(imports + logic, ref["path"], "exec")


def read_only(output=None, window=None, calendar=None):
    def restriction(event, args):
        if event.startswith(("socket.", "subprocess.")) or event in ("fcntl.flock", "fcntl.lockf"):
            raise PermissionError("PRICE77_B_NO_NETWORK_CHILDREN_OR_LOCK_ACQUISITION")
        if event in {"os.remove", "os.rename", "os.mkdir", "os.rmdir", "os.chmod", "os.utime", "os.link", "os.symlink"}:
            raise PermissionError("PRICE77_B_NO_WRITE")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            p = Path(os.fsdecode(args[0])).resolve()
            if p.name.endswith(".lock") or (args[2] or 0) & audit.WRITE:
                raise PermissionError("PRICE77_B_NO_WRITE_OR_LOCK_OPEN")
            if output is not None and p.is_relative_to(audit.PROJECT):
                need(p == calendar or p == window or p.is_relative_to(output) or p.suffix in {".py", ".pyc", ".json"},
                     "PRICE77_B_UNEXPECTED_QUOTE_OR_VENDOR_BODY")
    return restriction


def verified_bucket(bucket):
    need(bucket in BUCKETS and __debug__, "PRICE77_RETRY_B_ONLY_EXACT_BUCKETS_WITH_ASSERTIONS")
    initial_retry_check(RETRY / "fresh-002")
    old, plan = failed_first_pass()
    parent = retry_parent(old)
    result = retry_bucket(bucket, parent, old)
    expected, = [r for r in plan["buckets"] if r["bucket"] == bucket]
    control, code = original_oracle_code()
    calendar = Path(plan["date_axis"]["calendar_pin"]["path"])
    sys.addaudithook(read_only(result["output"], result["window"], calendar))
    context = {"output": result["output"], "window": result["window"], "m": result["commit"], "s": plan,
               "expected_bucket": expected, "expected_natives": result["ids"], "bucket_id": bucket}
    exec(code, context)
    out = context["out"]
    need(out["keys"] == expected["expected_keys"] == 107 * len(result["ids"])
         and out["independent_numeric_cases"] + out["independent_nonfinite_cases"] == 2 * len(result["ids"]),
         "PRICE77_RETRY_B_INDEPENDENT_EMA_RSI_AND_MISSING_COMPLETE_RANGE")
    need(fingerprint(Path(result["commit_ref"]["path"])) == result["commit_ref"]
         and fingerprint(Path(result["result"]["path"])) == result["result"]
         and body_pin(fingerprint(result["window"])) == old["buckets"][str(bucket)]["window_body"],
         "PRICE77_RETRY_B_OUTPUT_DRIFT_AFTER_ORIGINAL_REVIEW")
    return out | {"binding": {"independent_checker": control, "A_parent_wait": parent["wait_ref"],
                               "A_child_wait": result["wait"], "A_child_identity": result["identity"],
                               "A_body_open_audit": result["body_open_audit"], "window_handoff": parent["handoff_ref"],
                               "original_failed_A_parent": old["old_parent_wait"], "failed_window_input": old["buckets"][str(bucket)],
                               "same_inode": old["same_inode"], "commit": result["commit_ref"], "result": result["result"]},
                  "B_D74_body_reads": 0, "B_raw_vendor_body_reads": 0, "B_lock_opened": False, "formal_write": False}


if __name__ == "__main__":
    sys.dont_write_bytecode = True
    sys.addaudithook(read_only())
    try:
        args = sys.argv[1:]
        if args == ["old-evidence"]:
            old, _ = failed_first_pass()
            checker, _ = original_oracle_code()
            result = {"status": "FIRST_PASS_WINDOWS_AND_D74_RECEIPTS_REVERIFIED", "first_pass": old,
                      "original_independent_checker": checker, "price_payload_decoded": False,
                      "formula_calls": 0, "production_lock_opened": False}
        else:
            parser = ArgumentParser(description=__doc__)
            parser.add_argument("command", choices=["bucket"])
            parser.add_argument("bucket", type=int, choices=BUCKETS)
            board = RETRY / "fresh-002/controller_launch"
            parser.add_argument("--wait", type=Path, default=board / "WAIT.json")
            parser.add_argument("--window-handoff", type=Path, default=board / "WINDOW_HANDOFF.json")
            options = parser.parse_args()
            need(options.wait == board / "WAIT.json" and options.window_handoff == board / "WINDOW_HANDOFF.json",
                 "PRICE77_RETRY_B_CANONICAL_PARENT_AND_HANDOFF_ONLY")
            result = verified_bucket(options.bucket)
        print(json.dumps(result, ensure_ascii=False))
    except (AssertionError, KeyError, OSError, ValueError) as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(75) from None
