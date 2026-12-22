"""Bind Cross080_088 to actual Fiscal Wave31 Retry003 and the exact next formal append."""
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import shutil
import sys

HERE = Path(__file__).resolve().parent
WAVE = HERE.parent
SRC = WAVE / "preflight.py"
SRC_SHA = "696933cdf531b8641ff98c45e28cf29ac775bbc47de0d342f5fb93c601e8a2f5"


def load(path, digest, name):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != digest:
        raise ValueError("ORIGINAL_CROSS080_SOURCE_CHANGED:" + str(path))
    module = module_from_spec(spec_from_file_location(name, path))
    sys.modules[name] = module
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


Q = load(SRC, SRC_SHA, "_cross080_original_readonly")
O, R, C = Q.O, Q.R, Q.C
G = load(Q.W21 / "managed_candidate/preflight.py", "d5ced7e9704848a3f0a4bff76174767228b3b5cb9d088970db80723fef7af6b3",
         "_cross064_original_managed_gate")
need, pin, exact, at_path, zero = O.need, O.pin, O.exact, O.at_path, O.zero
SCOPE, SEGMENT, LOCK, PROJECT, ACTIVE_JOURNAL, YEAR_QUEUE, QUEUE_SHA = (
    O.SCOPE, Q.SEGMENT, O.LOCK, O.PROJECT, O.ACTIVE_JOURNAL, O.YEAR_QUEUE, O.QUEUE_SHA)
SECOND_OWNER, THIRD_OWNER, FOURTH_OWNER, FIFTH_OWNER = G.SECOND_OWNER, G.THIRD_OWNER, G.FOURTH_OWNER, G.FUTURE_OWNER
FUTURE_OWNER = R.R.OWNER_ROOT / R.R.OWNER_PATTERN.format(part=SEGMENT)
READY = G.READY
FISCAL_READY = "ORIGINAL_WAVE31_FORMAL138_AND_FIVE_CROSS_RELEASES_VERIFIED"
PENDING = "WAIT_ACTUAL_WAVE31_RETRY003_FORMAL138_AND_SAME_INODE_RELEASE"
DRIVER = Q.F31 / "managed_retry003/managed.py"
DRIVER_SHA = "be20626116ea90efc8f68072f6ccbefc736d0f753b6226251c06f7c7525a91ee"
FISCAL_HOME = DRIVER.parent / "attempt-003"
FISCAL_BOARD = FISCAL_HOME / "controller_launch"
FISCAL_RUN = FISCAL_HOME / "run-001"
FISCAL_FINAL = Q.F31 / "adoption_candidate/FINAL_READBACK.json"
FISCAL_PUBLISHER = FISCAL_FINAL.with_name("adopt.py")
FISCAL_PUBLISHER_SHA = "8285a5379f22eb0eb80149b5b32eca8ee2af6bc1b0578d80e55f081653efe3cb"
VENV = PROJECT / ".venv-qlib/bin/python"
FISCAL_COUNTS = Q.F31_COUNTS
PY_FLAGS = ["-I", "-B", "-u"]
STAGE_SHA = "57aed694dda52756f65b2ca7a053dc7da53ba37b2d55f0231343d5caf80dbf02"
ORDER_SHA = "718f1b5335e86e28dde6d8837544870098fa2056c1850152d3d696bc0ae01c01"
FISCAL_PIDS = (75103, 75129)

# This module owns its imported copy. The archived attempt-001 failure is left unchanged on disk.
Q.F31_HOME, Q.F31_BOARD, Q.F31_ADOPT, Q.F31_FINAL = FISCAL_HOME, FISCAL_BOARD, FISCAL_FINAL.parent, FISCAL_FINAL


def verify_command(argv, role, stage, tail):
    need(argv[:5] == [str(VENV), *PY_FLAGS, str(DRIVER)] and argv[5:] == tail,
         "WAVE31_RETRY003_ISOLATION_OR_EXACT_ENTRY_REQUIRED:" + role)
    need(argv[-1] == stage["sha256"] or role == "parent", "WAVE31_RETRY003_STAGE_NOT_BOUND:" + role)


def retry003(expected_books, inode, day_month, prior):
    driver = Q.sealed(DRIVER, DRIVER_SHA)
    stage_path, order_path = FISCAL_HOME / "STAGING.json", FISCAL_HOME / "CONTROLLER_ORDER.json"
    stage_ref, order_ref = Q.sealed(stage_path, STAGE_SHA), Q.sealed(order_path, ORDER_SHA)
    stage, order = at_path(stage_ref, stage_path), at_path(order_ref, order_path)
    parent_path = FISCAL_BOARD / "LAUNCH.json"
    parent_ref = pin(parent_path)
    parent = at_path(parent_ref, parent_path)
    verify_command(parent["argv"], "parent", stage_ref, ["run", stage_ref["sha256"], order_ref["sha256"]])
    need(parent["scope"] == order["scope"] == stage["scope"] == Q.F31_SCOPE
         and parent["source"] == "ACTUAL_CHILD_LAUNCH" and (parent["pid"], order["staging"], parent["order"]) ==
         (FISCAL_PIDS[0], stage_ref, order_ref) and parent["staged"] == stage_ref
         and order["schema"] == "WAVE31_FISCAL_CONTROLLER_ORDER_RETRY003_V1"
         and order["status"] == "RELEASED_FOR_THIS_SCOPE"
         and order["formal_files"] == expected_books == stage["predecessors"]["current_bookkeeping"]["books"]
         and stage["predecessors"]["day05_month29_formal"] == day_month["formal"]
         and stage["predecessors"]["cross064"]["terminal"] == prior["native_terminal"]
         and stage["predecessors"]["cross064"]["release"] == prior["same_inode_release"]
         and stage["shared_lock"] == order["shared_lock"] == inode
         and stage["implementation"] == driver
         and (stage["expected_keys"], stage["expected_samples"]) == (Q.F31_KEYS, Q.F31_SAMPLES),
         "WAVE31_RETRY003_STAGE_ORDER_OR_SIGNED_ANCESTRY_CHANGED")
    admit = pin(FISCAL_RUN / "admission.json")
    admission = exact(admit)
    need(admission["pid"] == parent["pid"] and admission["parent_identity"] == parent["identity"]
         and admission["staged"] == stage_ref and admission["predecessors"]["ready"] is True
         and admission["predecessors"]["queue_predecessors"] == stage["predecessors"]
         and admission["predecessors"]["controller_order_receipt"] == order_ref
         and (admission["lock_device"], admission["lock_inode"]) == (inode["device"], inode["inode"]),
         "WAVE31_RETRY003_NATIVE_PARENT_ADMISSION_CHANGED")
    children = {}
    for role in ("compute", "check"):
        phase_path = FISCAL_RUN / f"{role}.launch.json"
        identity_path = FISCAL_RUN / f"{role}.identity.json"
        if not phase_path.is_file() or not identity_path.is_file():
            if role == "compute":
                raise ValueError("WAVE31_RETRY003_ORIGINAL_COMPUTE_LAUNCH_MISSING")
            continue
        phase_ref, identity_ref = pin(phase_path), pin(identity_path)
        phase, identity = exact(phase_ref), exact(identity_ref)
        fd = phase["argv"][7]
        need(type(fd) is str and fd.isdecimal() and int(fd) >= 3, "INVALID_INHERITED_DESCRIPTOR_IN_WAVE31_ARGUMENTS")
        verify_command(phase["argv"], role, stage_ref, ["child", role, fd, stage_ref["sha256"]])
        need(phase["pid"] == identity["pid"] and identity["ppid"] == parent["pid"]
             and phase["observed_process_identity"] == [identity["pid"], identity["start_identity"]]
             and (phase["heavy_lock_device"], phase["heavy_lock_inode"]) == (inode["device"], inode["inode"])
             and (identity["inherited_lock_device"], identity["inherited_lock_inode"]) == (inode["device"], inode["inode"])
             and identity["staged_sha256"] == stage_ref["sha256"]
             and (role != "compute" or identity["pid"] == FISCAL_PIDS[1]),
             "WAVE31_RETRY003_SAME_INODE_CHILD_OR_IDENTITY_CHANGED:" + role)
        ended_path = FISCAL_RUN / f"{role}.exit.json"
        ended_ref = pin(ended_path) if ended_path.is_file() else None
        if ended_ref:
            ended = exact(ended_ref)
            need(ended["source"] == "OWN_SUBPROCESS_WAIT" and ended["pid"] == phase["pid"]
                 and ended["launched"] == phase_ref and ended["argv"] == phase["argv"] and type(ended["exit_code"]) is int,
                 "WAVE31_RETRY003_REAL_PHASE_WAIT_OR_ARGV_CHANGED:" + role)
        children[role] = {"launch": phase_ref, "identity": identity_ref, "pid": phase["pid"], "wait": ended_ref,
                          "exit": ended["exit_code"] if ended_ref else None}
    buckets = {}
    for month in Q.F31_PERIODS:
        paths = sorted((FISCAL_RUN / "output" / f"period={month}").glob("bucket=*/commit.json"))
        observed = 0
        for path in paths:
            row = exact(pin(path))
            bucket = int(path.parent.name.split("=", 1)[1])
            counts = stage["calendar"][month]["keys_by_bucket"]
            expected = counts[f"{bucket:02d}"] if isinstance(counts, dict) else counts[bucket]
            need(row["period"] == month and row["bucket"] == bucket and row["keys"] == expected,
                 "WAVE31_RETRY003_BUCKET_COMMIT_METADATA_CHANGED:" + str(path))
            observed += row["keys"]
        buckets[month] = {"seen": len(paths), "expected": 64, "keys_in_observed_commits": observed}
    return {"driver": driver, "staging": stage_ref, "order": order_ref, "parent": parent_ref,
            "admission": admit, "parent_pid": parent["pid"], "children": children, "bucket_metadata": buckets}


def final_custody(inode, day_month, fifth, running):
    publisher = Q.sealed(FISCAL_PUBLISHER, FISCAL_PUBLISHER_SHA)
    fiscal, code = Q.fiscal31_actual(inode, day_month, fifth)
    terminal = exact(fiscal["native_terminal"])
    parent = exact(fiscal["actual_parent"])
    final = at_path(fiscal["formal"], FISCAL_FINAL)
    need(terminal["staging"] == running["staging"] and terminal["order"] == running["order"]
         and parent["launch"] == running["parent"]
         and parent["pid"] == running["parent_pid"]
         and terminal["scope"] == Q.F31_SCOPE and running["children"].keys() == {"compute", "check"}
         and all(terminal["native"][role]["launch"] == child["launch"] and terminal["native"][role]["identity"] == child["identity"]
                 and terminal["native"][role]["wait"] == child["wait"] and zero(child["exit"])
                 for role, child in running["children"].items())
         and all(item["seen"] == 64 for item in running["bucket_metadata"].values())
         and sum(item["keys_in_observed_commits"] for item in running["bucket_metadata"].values()) == Q.F31_KEYS
         and fiscal["formal_at"] == final["at"],
         "WAVE31_RETRY003_FINAL_DOES_NOT_BIND_THE_SELECTED_REAL_RUNTIME")
    formal = exact(final["formal_receipt"])
    post = exact(final["post_wait"])
    post_launch = exact(post["launch"])
    binding = at_path(final["adoption_binding"], FISCAL_FINAL.with_name("ADOPTION_BINDING.json"))
    review = at_path(final["independent_review"], FISCAL_FINAL.with_name("INDEPENDENT_REVIEW.json"))
    need(post_launch["argv"] == [str(VENV), "-B", str(FISCAL_PUBLISHER), FISCAL_HOME.name, "post",
                                 final["adoption_binding"]["sha256"], final["independent_review"]["sha256"]]
         and formal["formal_index"] == fiscal["books"][C.INDEX]
         and formal["original_journal_review"] == final["independent_review"]
         and formal["actual_native_terminal"] == review["original_terminals"] == binding["terminal"]
         and binding["scope"] == Q.F31_PERIODS and binding["verification"] == terminal["production_verification"]
         and review["status"] == "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE31_EVIDENCE"
         and review["binding"] == final["adoption_binding"]
         and (tuple(review["before"]), tuple(review["after"])) == ((136, 52692606), FISCAL_COUNTS),
         "WAVE31_RETRY003_ORIGINAL_FORMAL_PUBLISHER_OR_INDEX_MISMATCH")
    return fiscal | {"event": final["formal_event"], "formal_index": formal["formal_index"], "publisher": publisher,
                     "actual_formal_wait": final["post_wait"]}, code


def live_readback(frozen, base, fourth, fifth, fiscal):
    inode = O.same_inode()
    files, refs, formal = R.R.formal_books(inode)
    need(fiscal["books"] == {Path(item["path"]).name: item for item in refs.values()}
         and fiscal["formal_index"] == refs["fiscal_index"]
         and tuple(formal["fiscal_axis_at_observation"][name] for name in ("accepted_months", "accepted_keys")) == FISCAL_COUNTS,
         "LIVE_FISCAL138_THREE_BOOKS_DIVERGE_FROM_REAL_FORMAL")
    events = [json.loads(line) for line in files["events"].read_bytes().splitlines()]
    matched = [row for row in events if row.get("task_id") == Q.F31_SCOPE and row.get("event") == fiscal["event"]["event"]]
    need(matched == [fiscal["event"]] and Q.F31_SCOPE in exact(refs["fiscal_index"])["pairs"],
         "LIVE_WAVE31_EVENT_OR_INDEX_NOT_EXACT")
    prior = G.G.prior_segments(base, inode) | {"fourth_segment": fourth, "fifth_segment": fifth}
    owners = sorted(str(path) for root in (R.R.OWNER_ROOT, O.GOAL, O.FACTOR / "本地自动流水线_2026-12-03/other39_cross26")
                    for path in root.glob("*2017*00*080*088*") if path.is_dir())
    owner_exists = FUTURE_OWNER.exists() or FUTURE_OWNER.is_symlink()
    need(not owners and not owner_exists, "WAVE22_PRESERVE_EXISTING_080_OWNER")
    pids = G.G.P.observe(inode)
    caps = frozen["original_caps"]
    capacity = {"free_bytes": shutil.disk_usage(FUTURE_OWNER.parent).free,
                "minimum_bytes": caps["disk_floor"] + caps["output_bytes"]}
    status = "WAIT_OTHER_PRODUCTION_INODE_OPENERS" if pids else READY
    if ACTIVE_JOURNAL.exists():
        status = "WAIT_SHARED_FORMAL_JOURNAL_ACTIVE"
    if capacity["free_bytes"] < capacity["minimum_bytes"]:
        status = "WAIT_ORIGINAL_DISK_FLOOR"
    predecessor = {"status": FISCAL_READY if status == READY else status, "observed_open_pids": pids,
                   "refs": {"same_inode_release": fiscal["same_inode_release"], "fiscal138": fiscal},
                   **{key: fiscal[key] for key in ("released_at", "formal_at", "actual_formal_wait", "actual_AB")}}
    predecessor["original_AB"] = predecessor.pop("actual_AB")
    need(refs == {key: pin(path) for key, path in files.items()} and O.same_inode() == inode,
         "WAVE22_BOOKKEEPING_OR_LOCK_METADATA_MOVED_DURING_PREVIEW")
    return {"status": status, "production_inode_metadata": inode, "current_bookkeeping": refs,
            "actual_cross26_previous": formal["readback"] | prior, "capacity": capacity,
            "historical_owners": {"suspect": owners, "future_owner_exists": owner_exists},
            "wave31_priority_predecessors": predecessor}, 0 if status == READY else 75


def assessment(*, live):
    frozen = Q.original_manifest()
    sealed = Q.sealed(WAVE / "INPUT_MANIFEST.json", "473cedec243413cb0661171ed11751bd5795401dbe2238f7db5799a5d62bae22")
    need(frozen == exact(sealed), "WAVE22_FROZEN_080_MANIFEST_DRIFT")
    fiscal_ref, fiscal, cross_ref, cross, cross_release, inode = C.upstream()
    fifth = Q.actual_cross(fiscal_ref, fiscal, cross_ref, cross, cross_release, inode)
    base = G.G.frozen_report()
    fourth, fourth_code = G.cross048(base)
    need(fourth_code == 0, "WAVE22_FOURTH_SEGMENT_CUSTODY_REQUIRED")
    waiting = Q.fiscal31_pending()
    day_month = Q.current_pair_and_books(fiscal_ref, fiscal, cross, cross_release, inode, after_fiscal=waiting is None)
    running = retry003(day_month["formal_books"], inode, day_month, fifth)
    publication = Q.sealed(FISCAL_PUBLISHER, FISCAL_PUBLISHER_SHA)
    report = {"scope": SCOPE, "segment": SEGMENT, "exact_segment": frozen["selected"],
              "original_queue": frozen["original_queue"], "original_release": frozen["original_release"],
              "native_template": frozen["old_native_A_B_route_reference_only"], "issued": False,
              "production_started": False, "production_lock_opened": False, "formal_write": False,
              "formal_credit": 0, "actual_cross064": fifth, "day_month_formal": day_month, "retry003": running,
              "expected_fiscal_publication": {"publisher": publication, "final_path": str(FISCAL_FINAL),
                                              "official_months_and_keys": list(FISCAL_COUNTS)}}
    if waiting:
        upstream, rc = waiting
        status = PENDING if rc == 75 else upstream["status"]
        return report | {"status": status, "wave31_priority_predecessors": upstream | {"status": status}}, rc
    fiscal_final, code = final_custody(inode, day_month, fifth, running)
    if not live:
        return report | {"status": "ACTUAL_FISCAL138_CONTROL_CUSTODY_VERIFIED_AWAIT_CONTROLLER_LIVE_PREVIEW",
                         "wave31_priority_predecessors": fiscal_final}, 75 - code
    observed, rc = live_readback(frozen, base, fourth, fifth, fiscal_final)
    return report | observed, rc


if __name__ == "__main__":
    from argparse import ArgumentParser
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--controller-live", action="store_true")
    args = parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "WAVE22_ISOLATED_READONLY_REQUIRED")
    sys.addaudithook(O.audit if args.controller_live else Q.fence)
    try:
        result, code = assessment(live=args.controller_live)
    except (ValueError, OSError, KeyError, TypeError, AssertionError, IndexError) as issue:
        result, code = {"status": "REFUSED_READONLY_PRESERVE", "reason": str(issue), "formal_credit": 0}, 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(code)
