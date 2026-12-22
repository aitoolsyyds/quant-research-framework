"""Run the original independent fixed-endpoint check on only the new owned output."""
import json
import os
from pathlib import Path
import sys

import audit
import custody
import managed

CHECK = audit.CONTROL / "verify_C100_fixed_prefix_bucket_v1.py"
CHECK_SHA = "6968dcb50622abb785dc1148faa3abff775317e6636dee9478041e4c75d527ca"


def readonly_reviewer(output, calendar):
    def gate(event, args):
        if event.startswith(("socket.", "subprocess.")) or event in ("fcntl.flock", "fcntl.lockf"):
            raise PermissionError("PRICE77_FRESH_REVIEW_NO_EXTERNAL_ACTION")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if path.is_relative_to(audit.PROJECT):
                if path.name.endswith(".lock") or args[2] & audit.WRITE:
                    raise PermissionError("PRICE77_FRESH_REVIEW_READONLY")
                custody.need(path.is_relative_to(output) or path == calendar or path.suffix in
                             {".json", ".py", ".pyc", ".log"}, "PRICE77_REVIEW_DATA_OUTSIDE_NEW_OWNED_WINDOW")
    return gate


def verify(bucket):
    custody.need(bucket in custody.FRESH and sys.flags.optimize == 0, "PRICE77_FRESH_REVIEW_EXACT_BUCKETS_ONLY")
    home = managed.BUCKETS / f"bucket_{bucket:02d}"
    output = home / "run1"
    custody.need(output.resolve() == output and output.is_dir(), "PRICE77_FRESH_REAL_NEW_OWNED_OUTPUT_REQUIRED")
    stage, sref = managed.read_stage(managed.pin(managed.STAGE)["sha256"])
    _, order = managed.read_order(managed.pin(managed.ORDER)["sha256"])
    row, = [b for b in stage["input"]["buckets"] if b["bucket"] == bucket]
    scope_ref = stage["input"]["approved_sources"]["c96_scope_and_readplan"]
    s = managed.doc(Path(scope_ref["path"]), scope_ref)
    calendar = Path(s["date_axis"]["calendar_pin"]["path"])
    sys.addaudithook(readonly_reviewer(output, calendar))
    review_board = managed.BOARD / f"bucket_{bucket:02d}"
    wait = managed.doc(review_board / "WAIT.json")
    launch = managed.doc(review_board / "LAUNCH.json", wait["launch"])
    identity = managed.doc(review_board / "IDENTITY.json")
    opens = managed.doc(review_board / "BODY_OPEN_AUDIT.json")
    lease = managed.doc(managed.BOARD / "LEASE.json")
    custody.need(wait["source"] == "OWN_SUBPROCESS_WAIT" and type(wait["native_exit"]) is int
                 and wait["native_exit"] == 0 and wait["scope"] == launch["scope"] == identity["scope"] == bucket
                 and wait["pid"] == launch["pid"] == identity["pid"] and identity["parent_pid"] == lease["pid"]
                 and identity["order"] == order and identity["stage"] == sref
                 and identity["same_inode"] == lease["same_inode"]
                 and opens["bucket"] == bucket and opens["expected_exit"] == 0 and opens["raw_vendor_body_opens"] == 0,
                 "PRICE77_FRESH_REVIEW_MISSING_REAL_OUTPUT_WAIT_OR_LEASE")
    frozen = [item["frozen_body_reference"] for item in row["d74"]["prepared_parts"]]
    custody.need(opens["data_bodies"] == sorted(ref["path"] for ref in frozen),
                 "PRICE77_FRESH_REVIEW_WRONG_ACTUAL_PREPARED_INPUTS")
    entries = [json.loads(line) for line in (output / "read_ledger.jsonl").read_bytes().splitlines()]
    pins = [{k: ref[k] for k in ("path", "bytes", "sha256")} for ref in frozen]
    custody.need(entries == [dict(ref, event=state) for ref in pins for state in ("STARTED", "RETURNED")],
                 "PRICE77_FRESH_REVIEW_PREPARED_READ_START_RETURN_PIN_DRIFT")
    m = managed.doc(home / "bucket_commit.json")
    result = managed.doc(output / "result.json")
    expected = next(b for b in s["buckets"] if b["bucket"] == bucket)
    natives = {item["native"] for item in expected["targets"]}
    custody.need(m["status"] == "COMPLETE_MATCH" and m["bucket"] == bucket and m["authority"] == order["sha256"]
                 and m["output_dir"] == str(output) and m["keys"] == result["keys"] == row["keys"]
                 and result["key_sha256"] == row["frozen_key_sha256"]
                 and result["parent_cache"] == {"mode": "PREPARED_WINDOW_ONE_PASS", "body_opens": len(pins),
                                                 "bytes": row["bytes_planned_first_consumer_pass"]}
                 and result["original_source_reads"] == result["effect_calls"] == 0 and not result["differences"]
                 and all(Path(name).name == name and (output / name).resolve() == output / name for name in m["members"])
                 and {part["native"] for part in result["outputs"]} == natives
                 and all(part["path"] == str(output / f'{part["native"]}.jsonl.gz') for part in result["outputs"]),
                 "PRICE77_FRESH_REVIEW_WRONG_RESULT_OR_MEMBER_SCOPE")
    ref, raw = audit.control(CHECK, CHECK_SHA)
    source = raw.decode()
    imports = source[:source.index("r=Path.cwd()")]
    logic = source[source.index("for name,pin in m['members'].items():"):source.index("with receipt_path.open('x')")]
    context = dict(p=home, s=s, m=m, expected_bucket=expected, expected_natives=natives, bucket_id=bucket)
    exec(compile(imports + logic, ref["path"], "exec"), context)
    return context["out"]


if __name__ == "__main__":
    try:
        custody.need(len(sys.argv) == 2, "PRICE77_FRESH_EXPLICIT_REVIEW_BUCKET_REQUIRED")
        print(json.dumps(verify(int(sys.argv[1])), ensure_ascii=False))
    except (AssertionError, KeyError, OSError, ValueError) as issue:
        print(str(issue), file=sys.stderr)
        raise SystemExit(75)
