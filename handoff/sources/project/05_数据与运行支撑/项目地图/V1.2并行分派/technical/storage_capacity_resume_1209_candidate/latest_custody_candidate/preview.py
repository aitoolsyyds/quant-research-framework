"""Read-only Wave29/Day04-Month43/Wave30 predecessor projection for the original preflight."""

from datetime import datetime, timezone
from hashlib import sha256
from io import BytesIO
from pathlib import Path
import importlib.util
import inspect
import json
import os
import sys
from types import SimpleNamespace


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[2]
ROOT = LANES.parents[2]
ORIGINAL = (HERE.parents[1] / "history_storage_pack_candidate/middle_year_capacity_sample_candidate"
            / "native_123136_2014_candidate")
WAVE = LANES / "fiscal/wave30_202103_202104_readonly_candidate"
HOME = WAVE / "managed_candidate/attempt-001"
BOARD = HOME / "controller_launch"
RUN = HOME / "run-001"
ADOPT = WAVE / "adoption_candidate"
OWNER = "fiscal162.202103.202104"
PERIODS = {"202103": 448416, "202104": 461700}
DAY_FINAL_SHA = "84b2a83bb462546cea123bea7105039f9e86626b7a6873427387d08b17a50b96"
W29_FINAL_SHA = "e4d4ec0d4027af367d61513298e412dbef0c5a18612872cc6b2665b738d26866"
STAGE_SHA = "ce10c94f192a74ebb2853c85591685ab5ad6ad0bbf3f7a2cc3ba02a4194498b3"
SOURCES = {
    "contract": (ORIGINAL / "contract.py", "a90e88192659db1d23ac7ae7009e54a3f3145fca34581fdff9eb1edd6e4ea72c"),
    "predecessor": (ORIGINAL / "predecessor.py", "875e5c64daa7ebbc8db2128f33887ec4c34ae20537b64b82260aeb0d05a85b97"),
    "storage_original_controller": (ORIGINAL / "controller.py", "fbab7740a793ee5fba477b0236d9ef6001be9499621ebe31a23a04d6739d44d9"),
    "storage_original_day_chain": (WAVE / "after_cross_day_month_candidate/preflight.py",
        "189564b74826a76c7047e40dbdd715cc804a7f5c8abb6e0018064e1b828a5f98"),
    "storage_original_day_launch_adapter": (WAVE / "managed_candidate/selected_chain.py",
        "48d9418c2de61a33a85a3df0aa3f27a46d4418240244a0d8ca94a68e3b47c9c4"),
}


def need(condition, label):
    if not condition:
        raise ValueError(label)


def safe_io(event, args):
    if event == "subprocess.Popen" and args[:2] == (
        "/usr/sbin/sysctl", ["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"]
    ):
        return
    if event == "open":
        name, mode, flags = args
        if isinstance(name, (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(name))
            need(path.name != "v12-heavy.lock" and path.suffix not in {".parquet", ".db", ".sqlite", ".sqlite3"},
                 "READ_ONLY_PREVIEW_REFUSES_LOCK_OR_DATA_BODY")
        need(not flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND),
             "READ_ONLY_PREVIEW_REFUSES_WRITES")
    need(not event.startswith(("subprocess.", "socket.", "fcntl."))
         and event not in {"os.fork", "os.posix_spawn", "os.system", "os.exec", "os.chmod", "os.remove",
                           "os.mkdir", "os.rmdir", "os.rename", "os.symlink", "os.link", "os.truncate"}
         and not event.startswith("sqlite3."), "READ_ONLY_PREVIEW_REFUSES_SIDE_EFFECTS")


def load(name):
    path, digest = SOURCES[name]
    need(path.resolve(strict=True) == path and sha256(path.read_bytes()).hexdigest() == digest, "SOURCE_PIN_DRIFT:" + name)
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


class HistoricalBook:
    def __init__(self, path, raw):
        self.path, self.raw = path, raw

    def open(self, mode):
        need(mode == "rb", "HISTORICAL_BOOK_ONLY_BINARY_READ")
        return BytesIO(self.raw)


class HistoricalBooks:
    def __init__(self, original, raw):
        self.original, self.raw = original, raw

    def __truediv__(self, name):
        return HistoricalBook(self.original / name, self.raw[name])


def original_baseline(chain, old, day, baseline, admitted):
    oldrefs = old["formal_books"]
    day_axes = {"OTHER39_daily6_formal_axis_current": (906, 54092922), "MONTH61_formal_axis_current": (664, 19121914)}
    after = json.loads(baseline[chain.PROGRESS])
    chain.require_fiscal(after)
    need({key: (admitted[key]["accepted_bucket_years"], admitted[key]["accepted_keys"])
          for key in day_axes} == day_axes
         and {key: [after[key]["accepted_bucket_years"], after[key]["accepted_keys"]]
              for key in day_axes} == day["counts"], "DAY04_MONTH43_OLD_AND_NEW_AXES_DIVERGED")
    progress = after | {key: admitted[key] for key in day_axes}
    oldraw = {chain.INDEX: baseline[chain.INDEX],
              chain.EVENTS: baseline[chain.EVENTS][:oldrefs[chain.EVENTS]["bytes"]],
              chain.PROGRESS: (json.dumps(progress, ensure_ascii=False, indent=2) + "\n").encode()}
    need({key: chain.signature(chain.CONTROL / key, raw) for key, raw in oldraw.items()} == oldrefs,
         "HISTORICAL_WAVE29_THREE_BOOK_BYTES_DIVERGED")
    events = day["formal_events"]
    need([value["slots"] for value in events] == [[chain.MONTH], [chain.DAY]]
         and [value["event"] for value in events] == ["MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2",
                                                     "OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1"],
         "DAY04_MONTH43_EXACT_TWO_EVENT_IDENTITIES_REQUIRED")
    suffix = b"".join((json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n").encode() for event in events)
    need(baseline[chain.EVENTS] == oldraw[chain.EVENTS] + suffix, "DAY04_MONTH43_EXACT_BYTE_APPEND_REQUIRED")
    return oldraw, {"wave29_books": oldrefs, "day04_month43_books": day["formal_books"],
                    "fiscal_months": 134, "fiscal_keys": 51782490, "exact_appended_scopes": [chain.MONTH, chain.DAY],
                    "other_axes_byte_pinned_in_both_snapshots": True}


def old_chain(prior, original_validate, chain, oldraw):
    book, pin = prior.BOOK, prior.pin
    env = dict(original_validate.__globals__)
    source = inspect.getsource(original_validate)
    literal = 'day["status"] == "DAILY03_MONTH36_NATIVE_AND_FORMAL_READ_BACK"'
    need(source.count(literal) == 1, "ORIGINAL_LEGACY_LABEL_SITE_DRIFT")

    def verify_day03_month36(day, refs):
        day_scope = ["other39-daily6.03.2024", "month61.36.2018"]
        expected_outer = prior.DAY / "controller_after_cross_run_001/RESULT.json"
        expected_board = prior.DAY / "managed_pair_candidate/controller_runs/day03-month36-after-cross032-040"
        older = chain.exact(refs["formal"], prior.DAY / "adoption_candidate/FINAL_READBACK.json")
        closed = chain.exact(refs["terminal"], expected_board / "NATIVE_TERMINAL_READBACK.json")
        wait = chain.exact(refs["parent"], expected_board / "WAIT.json")
        formal_wait = chain.exact(refs["formal_parent"], prior.DAY / "adoption_candidate/post-001/POST_WAIT.json")
        chain.exact(refs["formal_post"], prior.DAY / "adoption_candidate/FORMAL_POST.json")
        need(refs["outer"] == chain.pin(expected_outer, "8e57abb836e626076d83e2138cf160964e2e8138e0b6b2b77342282c91db829a")
             and day["status"] == "DAILY02_MONTH33_NATIVE_AND_FORMAL_READ_BACK"
             and day["job"] == expected_board.name and day["pair"] == older["scope"] == closed["pair"] == day_scope
             and day["formal"] == refs["formal"] and day["counts"] == older["counts"]
             and older["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED"
             and closed["status"] == "ACTUAL_PAIR_DAY03_MONTH36_RELEASED"
             and older["native_readback"] == refs["terminal"] and older["same_inode_release"] == refs["release"]
             and older["native_wait"] == refs["parent"] and older["post_wait"] == refs["formal_parent"]
             and wait["source"] == "ACTUAL_PARENT_WAIT" and chain.zero(wait["native_exit"])
             and formal_wait["source"] == "ACTUAL_PARENT_WAIT" and chain.zero(formal_wait["native_exit"]),
             "WAVE29_LEGACY_LABEL_WITHOUT_EXACT_DAY03_MONTH36_REAL_PROOF")
        return True

    env.update(BOOK=HistoricalBooks(book, oldraw), verify_day03_month36=verify_day03_month36,
               pin=lambda path: (chain.signature(path.path, path.raw) if isinstance(path, HistoricalBook) else pin(path)))
    exec(compile(source.replace(literal, 'verify_day03_month36(day, prior["daily_month"])', 1),
                 str(ORIGINAL / "predecessor.py"), "exec"), env)
    return env["validate"]()


def required(path, pending):
    if not path.exists():
        raise pending("WAIT_WAVE30_ORIGINAL_RECEIPT:" + path.name)
    need(path.is_file() and path.resolve() == path, "ORIGINAL_RECEIPT_PATH_DRIFT:" + path.name)
    return path


def validate_books(chain, live, baseline, future, formal_ref, verification):
    event = future["formal_event"]
    raw_suffix = (json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n").encode()
    need(live[chain.EVENTS] == baseline[chain.EVENTS] + raw_suffix, "EXACT_ONE_WAVE30_EVENT_APPEND_REQUIRED")
    need(event["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1" and event["task_id"] == OWNER
         and event["periods"] == list(PERIODS)
         and (event["added_keys"], event["accepted_keys"], event["prespecified_numeric_cases"]) ==
         (910116, 52692606, 5832), "WRONG_WAVE30_FORMAL_EVENT")
    before, after = (json.loads(item[chain.INDEX]) for item in (baseline, live))
    old_pairs, new_pairs = before.pop("pairs"), after.pop("pairs")
    chain.times(before.pop("updated_at"), event["at"])
    need(after.pop("updated_at") == event["at"], "WAVE30_FISCAL_INDEX_CLOCK_MISMATCH")
    need(before == after and OWNER not in old_pairs and set(new_pairs) == set(old_pairs) | {OWNER}
         and {key: new_pairs[key] for key in old_pairs} == old_pairs, "UNRELATED_FISCAL_INDEX_CHANGE")
    record = new_pairs[OWNER]
    need(record["task_id"] == OWNER and record["structure_keys"] == 910116
         and record["prespecified_numeric_cases"] == 5832 and set(record["months"]) == set(PERIODS)
         and all(record["months"][month]["keys"] == amount
                 and record["months"][month]["prespecified_numeric_cases"] == 2916 for month, amount in PERIODS.items())
         and record["recovery"] == event["standalone_recovery"]
         and record["recovery"]["verification"] == verification, "EXACT_WAVE30_INDEX_RECORD_REQUIRED")
    before, after = (json.loads(item[chain.PROGRESS]) for item in (baseline, live))
    old, new = before.pop(chain.FISCAL), after.pop(chain.FISCAL)
    chain.times(before.pop("at"), event["at"])
    need(after.pop("at") == event["at"], "WAVE30_PROGRESS_CLOCK_MISMATCH")
    need(before == after, "UNRELATED_PROGRESS_AXIS_CHANGE")
    unchanged = set(old) - {"accepted_keys", "accepted_periods", "percent", "scope"}
    need(set(old) == set(new) and all(old[key] == new[key] for key in unchanged)
         and new["accepted_periods"] == old["accepted_periods"] + list(PERIODS)
         and len(set(new["accepted_periods"])) == 136
         and len(new["accepted_periods"]) == 136 and new["accepted_keys"] == 52692606
         and abs(new["percent"] - 52692606 / old["planned_keys"] * 100) < 1e-10
         and new["scope"] == old["scope"].replace("134 complete months", "136 complete months"),
         "EXACT_WAVE30_FISCAL_PROGRESS_APPEND_REQUIRED")
    need(future["formal_receipt"] == formal_ref, "WAVE30_EVENT_PRODUCT_BINDING_DRIFT")


def future_chain(chain, pending, refs, live, baseline, day, inode):
    final_path = required(ADOPT / "FINAL_READBACK.json", pending)
    final_ref = chain.pin(final_path)
    final = chain.exact(final_ref, final_path)
    need(final["status"] == "WAVE30_FISCAL136_READBACK" and final["scope"] == OWNER,
         "WRONG_WAVE30_TERMINAL_SCOPE_OR_STATUS")
    required(BOARD / "SAME_INODE_RELEASE.json", pending)
    required(BOARD / "NATIVE_TERMINAL_READBACK.json", pending)
    required(ADOPT / "FORMAL_ACCEPTANCE.json", pending)
    terminal = chain.exact(final["native_readback"], BOARD / "NATIVE_TERMINAL_READBACK.json")
    release = chain.released(final["same_inode_release"], BOARD / "SAME_INODE_RELEASE.json", inode)
    stage_ref = chain.pin(HOME / "STAGING.json", STAGE_SHA)
    stage = chain.exact(terminal["staging"], HOME / "STAGING.json")
    verification = terminal["production_verification"]
    chain.exact(verification, HOME / "VERIFICATION.json")
    wait = chain.exact(final["native_wait"], BOARD / "WAIT.json")
    launch = chain.exact(wait["launch"], BOARD / "LAUNCH.json")
    formal = chain.exact(final["formal_receipt"], ADOPT / "FORMAL_ACCEPTANCE.json")
    accepted = chain.exact(formal["actual_native_terminal"], ADOPT / "NATIVE_TERMINAL_READBACK.json")
    need(stage_ref == terminal["staging"] and stage["baseline"]["fiscal_transaction_files"] == day["formal_books"]
         and stage["predecessors"]["latest_release"] == day["same_inode_release"]
         and stage["shared_lock"] == terminal["published_under_same_inode"] == inode
         and stage["scope"] == terminal["scope"] == terminal["wave30_scope"] == wait["scope"] == launch["scope"] == OWNER
         and wait["source"] == "ACTUAL_PARENT_WAIT" and launch["source"] == "ACTUAL_CHILD_LAUNCH"
         and chain.zero(wait["native_exit"]) and chain.zero(terminal["parent_exit_code"]) and wait["pid"] == launch["pid"]
         and (terminal["keys"], terminal["fixed_samples"]) == (910116, 5832)
         and terminal["parent_actual_wait"] == release["native_parent_wait"] == final["native_wait"]
         and terminal["release"] == final["same_inode_release"]
         and verification == release["production_verification"] == accepted["production_verification"],
         "EXACT_WAVE30_NATIVE_PARENT_AND_RELEASE_REQUIRED")
    for key, name in (("stdout", "native.stdout"), ("stderr", "native.stderr")):
        chain.exact(wait[key], BOARD / name, as_bytes=True)
    for role in ("compute", "check"):
        phase = terminal["native"][role]
        child = chain.exact(phase["wait"], RUN / (role + ".exit.json"))
        start = chain.exact(phase["launch"], RUN / (role + ".launch.json"))
        chain.exact(phase["identity"], RUN / (role + ".identity.json"))
        need(phase["ppid"] == wait["pid"] and phase["pid"] == child["pid"] == start["pid"]
             and child["source"] == "OWN_SUBPROCESS_WAIT" and chain.zero(child["exit_code"])
             and chain.zero(phase["exit_code"]) and child["launched"] == phase["launch"],
             "EXACT_WAVE30_CHILD_WAIT_REQUIRED:" + role)
    post_path = Path(final["post_wait"]["path"])
    need(post_path.parent.parent == ADOPT and post_path.parent.name in {"post-001", "post-002"}
         and post_path.name == "POST_WAIT.json", "WAVE30_FOREIGN_FORMAL_PARENT")
    post = chain.exact(final["post_wait"], required(post_path, pending))
    post_launch = chain.exact(post["launch"], post_path.with_name("POST_LAUNCH.json"))
    intent = chain.exact(post["intent"], post_path.with_name("POST_INTENT.json"))
    stdout = chain.exact(post["stdout"], post_path.with_name("post.stdout"), as_bytes=True)
    chain.exact(post["stderr"], post_path.with_name("post.stderr"), as_bytes=True)
    returned = json.loads(stdout.strip().splitlines()[-1])
    chain.exact(final["adoption_binding"], ADOPT / "ADOPTION_BINDING.json")
    chain.exact(final["independent_review"], ADOPT / "INDEPENDENT_REVIEW.json")
    need(formal["status"] == "PASS_FISCAL_202103_202104_OFFICIAL" and formal["scope"] == formal["task"] == OWNER
         and formal["added"] == [OWNER] and chain.zero(formal["repeat_added"])
         and (formal["official_months"], formal["official_keys"], formal["keys_this_pair"], formal["samples_this_pair"]) ==
         (136, 52692606, 910116, 5832) and formal["formal_index"] == refs[chain.INDEX]
         and formal["original_journal_review"] == final["independent_review"]
         and post["source"] == "ACTUAL_PARENT_WAIT" and chain.zero(post["exit"])
         and post_launch["source"] == "ACTUAL_CHILD_LAUNCH" and post["pid"] == post_launch["pid"]
         and post_launch["intent"] == post["intent"] and post["role"] == intent["role"] == "FORMAL_FISCAL_POST"
         and post["scope"] == intent["scope"] == OWNER and intent["binding"] == final["adoption_binding"]
         and intent["review"] == final["independent_review"] and intent["native_readback"] == final["native_readback"]
         and (returned == final["formal_receipt"] or returned.get("receipt") == final["formal_receipt"])
         and final["formal_books"] == refs, "EXACT_WAVE30_FORMAL_PARENT_AND_THREE_BOOKS_REQUIRED")
    chain.times(day["at"], launch["at"], terminal["native"]["compute"]["started"],
                terminal["native"]["compute"]["exited"], terminal["native"]["check"]["started"],
                terminal["native"]["check"]["exited"], wait["at"], release["acquired_at"],
                release["closed_at"], final["formal_event"]["at"], formal["at"], post["at"], final["at"])
    validate_books(chain, live, baseline, final, final["formal_receipt"], verification)
    need(chain.pin(final_path) == final_ref, "WAVE30_TERMINAL_MOVED_DURING_READ")
    return {"scope": OWNER, "formal_terminal": final_ref, "formal_books": refs, "release": final["same_inode_release"],
            "minimum_start": final["at"], "native_wait": final["native_wait"], "formal_wait": final["post_wait"]}


def latest(chain, prior, original_validate, pending, context):
    old_path = prior.ADOPT / "FINAL_READBACK.json"
    old_ref = chain.pin(old_path, W29_FINAL_SHA)
    old = chain.exact(old_ref, old_path)
    day_ref = chain.pin(chain.PAIR_FINAL, DAY_FINAL_SHA)
    day = chain.exact(day_ref, chain.PAIR_FINAL)
    baseline = {name: (HERE / "official_134_snapshot" / name).read_bytes() for name in chain.NAMES}
    upstream = {"final": old_ref, "release": old["same_inode_release"], "formal_at": old["at"]}
    lock_stat = prior.LOCK.lstat()
    inode = {"path": str(prior.LOCK), "device": lock_stat.st_dev, "inode": lock_stat.st_ino}
    cross = chain.cross_proof(upstream, inode)
    if cross is None:
        raise pending("WAIT_ORIGINAL_CROSS048_TERMINAL")
    chain.paired_post(day, old, upstream, cross, inode)
    admitted, copy_ref = chain.admitted_ancestor(upstream, old)
    need({name: chain.signature(chain.CONTROL / name, raw) for name, raw in baseline.items()} == day["formal_books"],
         "SEALED_134_BASELINE_HAS_DRIFTED")
    oldraw, ancestry = original_baseline(chain, old, day, baseline, admitted)
    wave29 = old_chain(prior, original_validate, chain, oldraw)
    need(wave29["official"] == old_ref and wave29["same_inode"] == inode, "WAVE29_ORIGINAL_PREVIEW_CUSTODY_DRIFT")
    stage_ref = chain.pin(HOME / "STAGING.json", STAGE_SHA)
    stage = chain.exact(stage_ref, HOME / "STAGING.json")
    need(stage["scope"] == OWNER and stage["shared_lock"] == inode
         and stage["baseline"]["fiscal_transaction_files"] == day["formal_books"]
         and stage["predecessors"]["day04_month43_formal"] == day_ref
         and stage["predecessors"]["latest_release"] == day["same_inode_release"],
         "WAVE30_ORIGINAL_STAGE_NO_LONGER_BINDS_134_AND_DAY04_MONTH43")
    live = {name: (chain.CONTROL / name).read_bytes() for name in chain.NAMES}
    refs = {name: chain.signature(chain.CONTROL / name, raw) for name, raw in live.items()}
    axis = json.loads(live[chain.PROGRESS])[chain.FISCAL]
    count = len(axis["accepted_periods"]), axis["accepted_keys"]
    context.update(verified_134={"wave29_original": wave29, "cross048": cross, "day04_month43_formal": day_ref,
                                "day04_month43_release": day["same_inode_release"], "old_progress_copy": copy_ref,
                                "three_book_ancestry": ancestry, "wave30_stage": stage_ref},
                   live_fiscal={"months": count[0], "keys": count[1]}, live_books=refs)
    need(all(chain.pin(chain.CONTROL / name) == refs[name] for name in chain.NAMES),
         "THREE_BOOKS_CHANGED_DURING_READ")
    if refs == day["formal_books"]:
        need(count == (134, 51782490) and not (ADOPT / "FINAL_READBACK.json").exists(),
             "WAVE30_TERMINAL_EXISTS_WITH_STALE_134_BOOKS")
        raise pending("WAIT_WAVE30_136_ACTUAL_NATIVE_FORMAL_AND_SAME_INODE_RELEASE")
    need(count == (136, 52692606), "UNAPPROVED_SUCCESSOR_OR_PARTIAL_BOOK_CHANGE")
    accepted = future_chain(chain, pending, refs, live, baseline, day, inode)
    need(all(chain.pin(chain.CONTROL / name) == refs[name] for name in chain.NAMES), "THREE_BOOKS_MOVED")
    context.update(verified_136=accepted)
    return wave29 | {"same_inode": inode, "latest_successor": accepted, "minimum_start": accepted["minimum_start"]}


def invoke_original(entry, prior, verify):
    saved, argv = prior.validate, sys.argv
    try:
        prior.validate, sys.argv = verify, [str(ORIGINAL / "controller.py"), "preview"]
        return entry.main()
    finally:
        prior.validate, sys.argv = saved, argv


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "USE_ISOLATED_PYTHON")
    sys.addaudithook(safe_io)
    c = load("contract")
    prior = load("predecessor")
    original_validate = prior.validate
    entry = load("storage_original_controller")
    day_launch = load("storage_original_day_launch_adapter")
    chain = SimpleNamespace(**day_launch.load().__globals__)
    context = {}
    flags = {"at": datetime.now(timezone.utc).isoformat(), "scope": c.SCOPE, "signed": False,
             "production_started": False, "production_lock_opened": False, "D74_body_opens": 0, "formal_credit": 0,
             "original_sources": {name: {"path": str(path), "sha256": digest}
                                  for name, (path, digest) in SOURCES.items()}}
    try:
        result, code = invoke_original(entry, prior, lambda: latest(chain, prior, original_validate, c.Pending, context))
        return flags | context | {"status": "ORIGINAL_PREFLIGHT_RETURNED", "result": result}, code
    except c.Pending as error:
        return flags | context | {"status": "ORIGINAL_PREFLIGHT_WAITING", "reason": str(error)}, 75
    except (OSError, ImportError, KeyError, TypeError, ValueError, AssertionError) as error:
        return flags | context | {"status": "ORIGINAL_PREFLIGHT_REFUSED", "reason": str(error)}, 2


if __name__ == "__main__":
    result, status = main()
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(status)
