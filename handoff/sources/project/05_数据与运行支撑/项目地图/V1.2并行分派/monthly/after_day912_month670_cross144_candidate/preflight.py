"""Scan the original two frozen queues from actual Day912/Month670."""
import argparse
import ast
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
PRIOR = MONTHLY / "after_day911_month669_cross128_candidate"
FINAL = PRIOR / "adoption_candidate/FINAL_READBACK.json"
FINAL_SHA = "a3006fa8225ae6835196c19fab305f9d18df5534c5a6718c1c5140b646ad953e"
SYNC = LANES.parent / "同步记录/2026-12-09_V1.2_日912月670正式与索引读回.json"
SYNC_SHA = "4d1608b5b2bb0675a6449145905a7f16fb17acbcf3d5d3f74c154c2af7d906ad"


def load(path, sha, name):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != sha:
        raise ValueError("EXACT_PRIOR_SOURCE_REQUIRED:" + path.name)
    spec = spec_from_file_location(name, path)
    loaded = module_from_spec(spec)
    sys.modules[name] = loaded
    spec.loader.exec_module(loaded)
    return loaded


P = load(MONTHLY / "after_day910_month668_cross112_candidate/preflight.py", "e1943b68dd8bf64ea20903e4c7d6e1d9abbaef12e4b1b619f87dabfaaf9f4946",
         "_previous_exact_day09_month36_queue")
V = P.V


def original_entries(output):
    original, guard = P.original_entries(output)
    guard.HERE = output
    original.PAIR_POST = FINAL
    prior_ref = V.Q.sealed(FINAL, FINAL_SHA)
    sync_ref = V.Q.sealed(SYNC, SYNC_SHA)
    formal, sync = V.exact(prior_ref), V.exact(sync_ref)
    receive = V.exact(formal["formal_post"])
    day, month = [V.exact(receive[role + "_candidate"]) for role in ("daily", "month")]
    wait = V.exact(formal["post_wait"])
    original.need(formal["status"] == receive["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
                  and formal["scope"] == [day["task_id"], month["scope"]] == ["other39-daily6.10.2024", "month61.43.2019"]
                  and (day["keys"], day["samples"], month["formal_keys"], month["independent_samples"]) == (61032, 72, 25315, 1464)
                  and formal["counts"] == sync["counts"] and prior_ref == sync["formal_readback"]
                  and wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int
                  and wait["native_exit"] == 0 and wait["at"] == formal["at"],
                  "EXACT_FORMAL_DAY912_MONTH670_AND_PUBLISHER_WAIT_REQUIRED")

    def verify(snapshot):
        original.need(original.formal_pins(snapshot) == formal["formal_books"],
                      "FORMAL_144_912_670_MOVED_REVIEW_ACTUAL_NEXT_APPEND")
        return {"events": formal["formal_events"]}, day, month

    original.verify_pair = verify
    # Preserve original queue/order matching while avoiding the old paused-progress file.
    source = MONTHLY / "wave29/preflight.py"
    raw = source.read_bytes()
    original.need(sha256(raw).hexdigest() == "bdebb20f878279dbddb006672433241fb5ca84fcfcd432aa71233d24508d5f6c",
                  "EXACT_ORIGINAL_QUEUE_SOURCE_REQUIRED")
    node = next(n for n in ast.parse(raw).body if isinstance(n, ast.FunctionDef) and n.name == "day_queue")
    body = ast.get_source_segment(raw.decode(), node)
    start = body.index("    accept = read(DAY_RECEIPT)")
    stop = body.index("    return matrix, pending", start)
    body = body[:start] + """    proof, candidate, _ = verify_pair(snapshot)
    need(latest == proof["events"][1] == booked[queue[queue.index(pending[0])-1]],
         "DAILY_PREVIOUS_FORMAL_NOT_CLOSED")
    terminal = candidate["lock_release"]
""" + body[stop:]
    changes = (
        ('matrix_file, queue_file, progress_file = (S.FROZEN / "ALL_SCOPE_READY.json",\n'
         '                                               H.QUEUE / "QUEUE.json", H.QUEUE / "PROGRESS.json")',
         'matrix_file, queue_file = S.FROZEN / "ALL_SCOPE_READY.json", H.QUEUE / "QUEUE.json"'),
        ('    old = [row["task"] for row in read(progress_file)]\n', ''),
        (' and queue[:len(old)] == old', ''),
        ('original_paused_progress=pin(progress_file), previous_event=latest,', 'previous_event=latest,'),
        ('previous_formal=pin(DAY_RECEIPT)', 'previous_formal=pin(PAIR_POST)'),
    )
    for old, new in changes:
        original.need(body.count(old) == 1, "ORIGINAL_CURRENT_QUEUE_REBIND_DRIFT:" + old)
        body = body.replace(old, new)
    exec(compile(body, str(source), "exec"), vars(original))
    return original, guard


def selected(queue, need):
    return P.selected(queue, need)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("scan", "daily", "monthly"))
    parser.add_argument("label")
    args = parser.parse_args()
    if not (sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__):
        raise ValueError("USE_ORIGINAL_ISOLATED_METADATA_RUNTIME")
    output = HERE / args.label
    if output.parent != HERE or output.resolve() != output or not args.label.startswith("readback-"):
        raise ValueError("EXACT_PRIVATE_READBACK_ROOT_REQUIRED")
    if args.action == "scan":
        output.mkdir()
    original, guard = original_entries(output)
    if args.action == "scan":
        guard.read_guard(set())
        return original.queue_scan()
    q = original.baseline()
    day, _ = selected(q, original.need)
    if args.action == "daily":
        ready = original.read(original.S.FROZEN / day / "execution_v1/READY.json")
        plan = original.read(original.checked(ready["first_bucket_plan"]))
        controls = {Path(plan[key]["path"]) for key in ("calendar", "qual_npz")}
        original.need({p.name for p in controls} == {"XNAS_alias_schedule_1971_2026.csv.gz", "roster.npz"},
                      "ONLY_ORIGINAL_CALENDAR_AND_ROSTER_METADATA")
        guard.read_guard(controls)
        guard.metadata_day(original, output)
        return original.daily_preflight()
    guard.read_guard({original.monthly.ELIGIBILITY})
    guard.metadata_month(original)
    return original.monthly_preflight()


if __name__ == "__main__":
    raise SystemExit(main())
