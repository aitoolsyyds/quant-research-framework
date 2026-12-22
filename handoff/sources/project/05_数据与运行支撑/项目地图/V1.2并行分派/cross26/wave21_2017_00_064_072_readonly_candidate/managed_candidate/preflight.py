"""Read 048_056 custody and the exact Wave30 fiscal handoff before Cross064_072."""
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys

HERE = Path(__file__).resolve().parent
WAVE = HERE.parent
CROSS = WAVE.parent
PRIOR = CROSS / "wave20_2017_00_048_056_readonly_candidate"
FISCAL = CROSS.with_name("fiscal") / "wave30_202103_202104_readonly_candidate"
FISCAL_HOME = FISCAL / "managed_candidate/attempt-001"
FISCAL_BOARD = FISCAL_HOME / "controller_launch"
ADOPT = FISCAL / "adoption_candidate"
FISCAL_FINAL = ADOPT / "FINAL_READBACK.json"


def source(path, digest):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != digest:
        raise ValueError("WAVE21_PINNED_SOURCE_CHANGED:" + str(path))
    return raw


def module(path, digest, name):
    from importlib.util import module_from_spec, spec_from_file_location
    raw = source(path, digest)
    result = module_from_spec(spec_from_file_location(name, path))
    sys.modules[name] = result
    exec(compile(raw, str(path), "exec"), vars(result))
    return result


R = module(WAVE / "preflight.py", "80f0837490c4b271ca5c130a0f02888ead9a57bb232b077b19bd0d08be0c7b42", "_cross064_readonly")
G = module(PRIOR / "gate.py", "fed21660e63453c493bfc91cf8bcc2b107ce951240177d762a8262f9b78224c7", "_cross048_gate")
O = R.O
need, pin, exact, at_path, zero = O.need, O.pin, O.exact, O.at_path, O.zero
SCOPE, SEGMENT, LOCK, PROJECT, ACTIVE_JOURNAL, YEAR_QUEUE, QUEUE_SHA = (
    O.SCOPE, R.SEGMENT, O.LOCK, O.PROJECT, O.ACTIVE_JOURNAL, O.YEAR_QUEUE, O.QUEUE_SHA)
SECOND_OWNER, THIRD_OWNER, FOURTH_OWNER = G.SECOND_OWNER, G.THIRD_OWNER, G.FUTURE_OWNER
FUTURE_OWNER = R.R.OWNER_ROOT / R.R.OWNER_PATTERN.format(part=SEGMENT)
FISCAL_SCOPE = "fiscal162.202103.202104"
COUNTS = (136, 52_692_606)
PERIODS = ["202103", "202104"]
KEYS, SAMPLES = 910_116, 5_832
READY = G.READY
FISCAL_READY = "ORIGINAL_WAVE30_FORMAL136_AND_FOUR_CROSS_RELEASES_VERIFIED"
PENDING = "WAIT_ACTUAL_WAVE30_FORMAL136_AND_SAME_INODE_RELEASE"
MANIFEST_SHA = "66e629ce5388e22007a9318908a122078d8f3c9a7bdc0ce708ad3bc5a1fa0206"
CROSS_READER_SHA = "667cd8de877604046505a8614499e669447b4bcdd93cf2a64db6ac56e094296f"


def frozen_report():
    live = R.manifest()
    need(sha256(R.wire(live).encode()).hexdigest() == MANIFEST_SHA,
         "WAVE21_EXACT_064_FROZEN_MANIFEST_DRIFT")
    return live


def cross048(base):
    observed, code = R.previous_observation(base)
    if observed["status"] != "048_CONTROL_RECEIPTS_VERIFIED_AWAIT_COORDINATOR_INDEPENDENT_READBACK":
        return observed, code
    refs = observed["receipts"]
    reader_path = PRIOR / "controller_live_wait_001/TERMINAL.stdout"
    reader_ref = pin(reader_path)
    reader = at_path(reader_ref, reader_path)
    terminal = exact(refs["native_terminal"])
    release = exact(refs["same_inode_release"])
    wait = exact(refs["native_parent_wait"])
    result = exact(refs["result"])
    O.parent(wait)
    need(reader_ref["sha256"] == CROSS_READER_SHA
         and (reader_path.parent / "WATCH.exit").read_text().strip() == "0"
         and (reader_path.parent / "TERMINAL.stderr").stat().st_size == 0
         and reader["status"] == "CROSS048_056_ACTUAL_TERMINAL_READBACK_WITHOUT_WRITES"
         and reader["terminal"] == refs["native_terminal"] and reader["actual_original_AB"] == terminal["native_phases"]
         and reader["same_inode_release"] == refs["same_inode_release"]
         and (reader["structure_keys"], reader["fixed_HELD_samples"], reader["formal_bucket_credit"]) == (16224, 15, 0)
         and reader["production_lock_opened"] is False and result == exact(wait["stdout"]),
         "WAVE21_ACTUAL_CROSS048_INDEPENDENT_READER_NOT_BOUND")
    return {"status": "ACTUAL_CROSS048_PARENT_AB_RELEASE_AND_INDEPENDENT_READER_VERIFIED",
            "terminal": refs["native_terminal"], "parent": refs["native_parent_wait"],
            "same_inode_release": refs["same_inode_release"], "completion": terminal["completion"],
            "reader": reader_ref, "closed_at": release["closed_at"]}, 0


def pending_wave30(board, final):
    wait_path = board / "WAIT.json"
    if wait_path.is_file():
        wait = at_path(pin(wait_path), wait_path)
        need(wait["scope"] == FISCAL_SCOPE and wait["source"] == "ACTUAL_PARENT_WAIT",
             "WAVE21_FOREIGN_WAVE30_PARENT")
        need(zero(wait["native_exit"]), "WAVE21_WAVE30_ACTUAL_PARENT_NONZERO_PRESERVE")
    files = {"formal_final": final, "native_parent": wait_path,
             "native_terminal": board / "NATIVE_TERMINAL_READBACK.json",
             "same_inode_release": board / "SAME_INODE_RELEASE.json"}
    absent = {role: str(path) for role, path in files.items() if not path.is_file()}
    if absent:
        return {"status": PENDING, "missing_actual_control_receipts": absent}, 75
    return None


def wave30_receipts(inode, cross, *, board=FISCAL_BOARD, adopt=ADOPT, home=FISCAL_HOME):
    final_path = adopt / "FINAL_READBACK.json"
    wait_path = board / "WAIT.json"
    waiting = pending_wave30(board, final_path)
    if waiting is not None:
        return waiting
    final_ref = pin(final_path)
    final = at_path(final_ref, final_path)
    need(final["status"] == "WAVE30_FISCAL136_READBACK" and final["scope"] == FISCAL_SCOPE,
         "WAVE21_EXACT_WAVE30_FORMAL_FINAL_SCOPE")
    formal = at_path(final["formal_receipt"], adopt / "FORMAL_ACCEPTANCE.json")
    terminal = at_path(final["native_readback"], board / "NATIVE_TERMINAL_READBACK.json")
    release = at_path(final["same_inode_release"], board / "SAME_INODE_RELEASE.json")
    wait = at_path(final["native_wait"], wait_path)
    O.parent(wait)
    launch = at_path(wait["launch"], board / "LAUNCH.json")
    stage = at_path(terminal["staging"], home / "STAGING.json")
    order = at_path(terminal["order"], home / "CONTROLLER_ORDER.json")
    proof_path = home / "VERIFICATION.json"
    verification = at_path(terminal["production_verification"], proof_path)
    prior = stage["predecessors"]["cross048"]
    native_entry = home.parent / "managed.py"
    producer = pin(native_entry)
    need(producer["sha256"] == "f98178869a2bb4e684d3877bb9f1cde522fd736a7abd4ef3a4f585cf6363b3df"
         and stage["implementation"] == producer
         and launch["argv"] == [str(O.PROJECT / ".venv-qlib/bin/python"), "-B", "-u", str(native_entry),
                                "run", terminal["staging"]["sha256"], terminal["order"]["sha256"]],
         "WAVE21_WAVE30_PINNED_PRODUCER_COMMAND_REQUIRED")
    need(final["native_wait"] == terminal["parent_actual_wait"] == release["native_parent_wait"]
         and terminal["release"] == final["same_inode_release"] and O.closure(release, inode)
         and terminal["production_verification"] == release["production_verification"]
         and terminal["status"] == "PASS_ACTUAL_WAVE18_PARENT_AND_A_B_AND_SAME_INODE_READBACK"
         and terminal["scope"] == terminal["wave30_scope"] == wait["scope"] == launch["scope"] == FISCAL_SCOPE
         and zero(terminal["parent_exit_code"]) and terminal["formal_posted"] is False
         and (terminal["keys"], terminal["fixed_samples"]) == (KEYS, SAMPLES)
         and terminal["published_under_same_inode"] == stage["shared_lock"] == order["shared_lock"] == inode
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == wait["pid"] == launch["identity"][0]
         and launch["staged"] == order["staging"] == terminal["staging"] and launch["order"] == terminal["order"]
         and order["status"] == "RELEASED_FOR_THIS_SCOPE" and order["scope"] == stage["scope"] == FISCAL_SCOPE
         and stage["periods"] == PERIODS and (stage["expected_keys"], stage["expected_samples"]) == (KEYS, SAMPLES)
         and prior["terminal"] == cross["terminal"] and prior["parent"] == cross["parent"]
         and prior["release"] == cross["same_inode_release"]
         and verification["task_identity"] == order["task_identity"]
         and verification["staged"] == terminal["staging"] and verification["shared_lock"] == inode
         and (verification["keys"], verification["prespecified_samples"],
              verification["prespecified_differences"]) == (KEYS, SAMPLES, 0),
         "WAVE21_WAVE30_NATIVE_PARENT_STAGE_OR_SAME_INODE_DRIFT")
    clocks = [cross["closed_at"], launch["at"]]
    for role in ("compute", "check"):
        phase = terminal["native"][role]
        child = at_path(phase["launch"], home / f"run-001/{role}.launch.json")
        identity = at_path(phase["identity"], home / f"run-001/{role}.identity.json")
        ended = at_path(phase["wait"], home / f"run-001/{role}.exit.json")
        need(ended["source"] == "OWN_SUBPROCESS_WAIT" and ended["launched"] == phase["launch"]
             and zero(ended["exit_code"]) and zero(phase["exit_code"])
             and child["pid"] == ended["pid"] == phase["pid"] == identity["pid"]
             and child["argv"] == ended["argv"] and child["argv_sha256"] == ended["argv_sha256"]
             and identity["ppid"] == phase["ppid"] == wait["pid"] and identity["start_identity"] == phase["start_identity"]
             and identity["staged_sha256"] == terminal["staging"]["sha256"]
             and (identity["inherited_lock_device"], identity["inherited_lock_inode"]) == (inode["device"], inode["inode"])
             and (child["at"], ended["at"]) == (phase["started"], phase["exited"])
             and phase["pid"] in terminal["wave_pids_absent_from_same_inode"],
             "WAVE21_WAVE30_EXACT_NATIVE_PHASE_REQUIRED:" + role)
        clocks.extend([child["at"], identity["at"], ended["at"]])
    review = at_path(final["independent_review"], adopt / "INDEPENDENT_REVIEW.json")
    binding = at_path(final["adoption_binding"], adopt / "ADOPTION_BINDING.json")
    at_path(review["original_terminals"], adopt / "NATIVE_TERMINAL_READBACK.json")
    post_board = Path(final["post_wait"]["path"]).parent
    need(post_board.parent == adopt and post_board.name in {"post-001", "post-002"},
         "WAVE21_WAVE30_WRONG_FORMAL_POST_OWNER")
    post = at_path(final["post_wait"], post_board / "POST_WAIT.json")
    post_launch = at_path(post["launch"], post_board / "POST_LAUNCH.json")
    intent = at_path(post["intent"], post_board / "POST_INTENT.json")
    adoption_entry = adopt / "adopt.py"
    need(pin(adoption_entry)["sha256"] == "81e3c295ae2d92edd5e09f2922ca0271342992e102f5aea3e5628332104b529e"
         and intent["argv"] == [str(O.PROJECT / ".venv-qlib/bin/python"), "-B", str(adoption_entry),
                                home.name, "post", final["adoption_binding"]["sha256"],
                                final["independent_review"]["sha256"]],
         "WAVE21_WAVE30_PINNED_FORMAL_POST_COMMAND_REQUIRED")
    need(post["source"] == "ACTUAL_PARENT_WAIT" and post_launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and post["scope"] == post_launch["scope"] == intent["scope"] == FISCAL_SCOPE
         and post["role"] == post_launch["role"] == intent["role"] == "FORMAL_FISCAL_POST"
         and zero(post["exit"]) and post["pid"] == post_launch["pid"] == post_launch["identity"][0]
         and post["intent"] == post_launch["intent"] and post_launch["argv"] == intent["argv"]
         and intent["binding"] == final["adoption_binding"] and intent["review"] == final["independent_review"]
         and intent["native_readback"] == final["native_readback"]
         and post["stdout"] == pin(post_board / "post.stdout") and post["stderr"] == pin(post_board / "post.stderr"),
         "WAVE21_WAVE30_ACTUAL_FORMAL_POST_NOT_BOUND")
    post_output = json.loads((post_board / "post.stdout").read_bytes().strip().splitlines()[-1])
    event = final["formal_event"]
    need(isinstance(post_output, dict)
         and (post_output == final["formal_receipt"] or post_output.get("receipt") == final["formal_receipt"])
         and review["status"] == "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE30_EVIDENCE"
         and review["scope"] == formal["scope"] == formal["task"] == event["task_id"] == FISCAL_SCOPE
         and binding["scope"] == PERIODS and binding["task_identity"] == order["task_identity"]
         and binding["terminal"] == review["original_terminals"]
         and binding["verification"] == terminal["production_verification"]
         and review["before"] == [134, 51_782_490] and review["after"] == list(COUNTS)
         and formal["status"] == "PASS_FISCAL_202103_202104_OFFICIAL" and formal["added"] == [FISCAL_SCOPE]
         and zero(formal["repeat_added"]) and (formal["official_months"], formal["official_keys"]) == COUNTS
         and (formal["keys_this_pair"], formal["samples_this_pair"]) == (KEYS, SAMPLES)
         and formal["original_journal_review"] == final["independent_review"]
         and formal["actual_native_terminal"] == review["original_terminals"]
         and review["binding"] == final["adoption_binding"]
         and formal["formal_index"] in final["formal_books"].values()
         and event["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1" and event["periods"] == PERIODS and (event["added_keys"], event["accepted_keys"], event["prespecified_numeric_cases"])
         == (KEYS, COUNTS[1], SAMPLES) and final["at"] == post["at"],
         "WAVE21_WAVE30_EXACT_ONCE_FORMAL_EVENT_NOT_BOUND")
    O.timestamps(*clocks, wait["at"], release["acquired_at"], release["closed_at"],
                 intent["at"], post_launch["at"], event["at"], formal["at"], post["at"])
    return {"status": FISCAL_READY, "formal": final_ref, "native_wait": final["native_wait"],
            "actual_formal_wait": final["post_wait"], "original_AB": terminal["native"],
            "same_inode_release": final["same_inode_release"], "released_at": release["closed_at"],
            "formal_at": final["at"], "books": final["formal_books"], "event": event,
            "formal_index": formal["formal_index"]}, 0


def controls():
    frozen = frozen_report()
    base = G.frozen_report()
    fourth, code = cross048(base)
    if code:
        return frozen, base, fourth, None, code
    inode = {key: base["lock"][key] for key in ("path", "device", "inode")}
    fiscal, code = wave30_receipts(inode, fourth)
    return frozen, base, fourth, fiscal, code


def live_readback(frozen, base, fourth, fiscal):
    """Coordinator observation after the actual formal predecessor closes."""
    inode = O.same_inode()
    files, refs, formal = R.R.formal_books(inode)
    need(fiscal["books"] == {Path(item["path"]).name: item for item in refs.values()}
         and fiscal["formal_index"] == refs["fiscal_index"]
         and tuple(formal["fiscal_axis_at_observation"][name] for name in ("accepted_months", "accepted_keys")) == COUNTS,
         "WAVE21_LIVE_FISCAL136_THREE_BOOKS_DIVERGE_FROM_FORMAL")
    progress, index = exact(refs["progress"]), exact(refs["fiscal_index"])
    events = [json.loads(line) for line in files["events"].read_bytes().splitlines()]
    matched = [row for row in events if row.get("task_id") == FISCAL_SCOPE
               and row.get("event") == fiscal["event"]["event"]]
    need(matched == [fiscal["event"]] and FISCAL_SCOPE in index["pairs"]
         and all(period in progress["FISCAL162_formal_axis_current"]["accepted_periods"] for period in PERIODS),
         "WAVE21_LIVE_WAVE30_EVENT_OR_INDEX_NOT_EXACT")
    prior = G.prior_segments(base, inode) | {"fourth_segment": fourth}
    owners = sorted(str(path) for root in (R.R.OWNER_ROOT, O.GOAL, O.FACTOR / "本地自动流水线_2026-12-03/other39_cross26")
                    for path in root.glob("*2017*00*064*072*") if path.is_dir())
    owner_exists = FUTURE_OWNER.exists() or FUTURE_OWNER.is_symlink()
    need(not owners and not owner_exists, "WAVE21_PRESERVE_EXISTING_064_OWNER")
    pids = G.P.observe(inode)
    caps = frozen["original_caps"]
    capacity = {"free_bytes": shutil.disk_usage(FUTURE_OWNER.parent).free,
                "minimum_bytes": caps["disk_floor"] + caps["output_bytes"]}
    status = READY
    if pids:
        status = "WAIT_OTHER_PRODUCTION_INODE_OPENERS"
    if ACTIVE_JOURNAL.exists():
        status = "WAIT_SHARED_FORMAL_JOURNAL_ACTIVE"
    if capacity["free_bytes"] < capacity["minimum_bytes"]:
        status = "WAIT_ORIGINAL_DISK_FLOOR"
    predecessor = {"status": FISCAL_READY if status == READY else status, "observed_open_pids": pids,
                   "refs": {"same_inode_release": fiscal["same_inode_release"], "fiscal136": fiscal},
                   **{key: fiscal[key] for key in ("released_at", "formal_at", "actual_formal_wait", "original_AB")}}
    need(refs == {key: pin(path) for key, path in files.items()} and O.same_inode() == inode,
         "WAVE21_BOOKKEEPING_OR_LOCK_METADATA_MOVED_DURING_PREVIEW")
    return {"status": status, "production_inode_metadata": inode, "current_bookkeeping": refs,
            "actual_cross26_previous": formal["readback"] | prior, "capacity": capacity,
            "historical_owners": {"suspect": owners, "future_owner_exists": owner_exists},
            "wave30_priority_predecessors": predecessor}, 0 if status == READY else 75


def assessment(*, live):
    frozen, base, fourth, fiscal, code = controls()
    report = {"scope": SCOPE, "segment": SEGMENT, "exact_segment": frozen["selected"],
              "original_queue": frozen["original_queue"], "original_release": frozen["original_release"],
              "native_template": frozen["original_A_B_rebound_reference_only"],
              "actual_cross048": fourth, "issued": False, "production_started": False,
              "production_lock_opened": False, "formal_write": False, "formal_credit": 0}
    if code:
        predecessor = fourth if fiscal is None else fiscal
        return report | {"status": predecessor["status"], "wave30_priority_predecessors": predecessor}, code
    if not live:
        return report | {"status": "WAVE30_CONTROL_CUSTODY_VERIFIED_AWAIT_CONTROLLER_LIVE_PREVIEW",
                         "wave30_priority_predecessors": fiscal}, 75
    observed, rc = live_readback(frozen, base, fourth, fiscal)
    return report | observed, rc


if __name__ == "__main__":
    from argparse import ArgumentParser
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--controller-live", action="store_true")
    args = parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "WAVE21_ISOLATED_READONLY_REQUIRED")
    sys.addaudithook(O.audit if args.controller_live else R.fence)
    try:
        value, code = assessment(live=args.controller_live)
    except (ValueError, OSError, KeyError, IndexError, TypeError, AssertionError) as issue:
        value, code = {"status": "REFUSED_READONLY_PRESERVE", "reason": str(issue), "formal_credit": 0}, 2
    print(json.dumps(value, ensure_ascii=False, indent=2))
    raise SystemExit(code)
