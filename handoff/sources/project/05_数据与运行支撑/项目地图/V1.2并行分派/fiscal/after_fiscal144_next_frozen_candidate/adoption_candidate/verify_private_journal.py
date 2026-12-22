"""Run the original fiscal writer and durable recovery on exact private 144-month copies."""

from copy import deepcopy
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from tempfile import mkdtemp
from types import FunctionType
import json
import os
import signal
import subprocess
import sys


ENTRY = Path(__file__).resolve()
HERE = ENTRY.parent
FAMILY = HERE.parent
ROOT = FAMILY.parents[4]
ORIGINAL = ROOT / "因子研究与量化选股/本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1"
LEDGER_SHA = "1b8b5f25638270ed2cd94178819e075574339c382cd6d8577f62eb38533b5926"
EVIDENCE_SHA = "dffc7b06d13579779c435a352a6f170eae6048a1d57e9a8a16375600ac11b8fb"
STAGE_PATH = FAMILY / "managed_candidate/attempt-001/STAGING.json"
STAGE_SHA = "4ca7723221fd739f8ad11761850f24eaee9cfbaee4bf411f5c32db020d0ed333"
TASK = "fiscal162.202201.202202"
PERIODS = {"202201": 526176, "202202": 530550}
BEFORE, AFTER, SAMPLES = (144, 56659500), (146, 57716226), 5832


def need(condition, label):
    if not condition:
        raise ValueError(label)


def fingerprint(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def load(name, path, digest):
    need(path.resolve() == path and fingerprint(path)["sha256"] == digest, "ORIGINAL_WRITER_SHA_DRIFT:" + path.name)
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def io_fence(folder):
    def audit(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            need(path.suffix not in {".parquet", ".gz", ".npz", ".zst"} and path.name != "v12-heavy.lock",
                 "PRIVATE_REVIEW_REFUSES_PRODUCER_BODIES_OR_PRODUCTION_LOCK")
            if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                need(path.is_relative_to(folder) or path == Path(os.devnull), "PRIVATE_WRITE_ROOT_REQUIRED:" + str(path))
        if event in {"os.mkdir", "os.remove", "os.rmdir", "os.rename"}:
            paths = args[:2] if event == "os.rename" else args[:1]
            need(all(Path(os.fsdecode(path)).resolve().is_relative_to(folder) for path in paths), "PRIVATE_MUTATION_ROOT_REQUIRED")
        if event == "subprocess.Popen":
            cmd = args[1]
            need(cmd[:5] == [sys.executable, "-I", "-B", str(ENTRY), "crash"]
                 and Path(cmd[5]).is_relative_to(folder), "PRIVATE_CRASH_SUBPROCESS_ONLY")
        need(not event.startswith("socket."), "PRIVATE_NO_NETWORK")
    sys.addaudithook(audit)


def stage_contract():
    need(fingerprint(STAGE_PATH)["sha256"] == STAGE_SHA, "ORIGINAL_WAVE35_SIGNED_STAGE_SHA_CHANGED")
    stage = json.loads(STAGE_PATH.read_bytes())
    need(stage["scope"] == TASK and stage["periods"] == list(PERIODS)
         and (stage["baseline"]["official_months"], stage["baseline"]["official_keys"]) == BEFORE,
         "EXACT_144_MONTH_WAVE35_BASELINE_CHANGED")
    return stage


def books(ctl, ledger):
    return {name: ledger.read(ctl / name) for name in ledger.NAMES}


def axes(raw, ledger):
    data = json.loads(raw[ledger.PROGRESS])
    fiscal = data[ledger.AXIS]
    need(data["OTHER39_daily6_formal_axis_current"]["accepted_bucket_years"] == 912
         and data["MONTH61_formal_axis_current"]["accepted_bucket_years"] == 670, "OTHER_ACTIVE_AXES_CHANGED")
    return len(fiscal["accepted_periods"]), fiscal["accepted_keys"]


def snapshot(raw, ledger):
    progress = json.loads(raw[ledger.PROGRESS])
    index = json.loads(raw[ledger.INDEX])
    periods = progress[ledger.AXIS]["accepted_periods"]
    owned = list(index["baseline_periods"]) + [month for pair in index["pairs"].values() for month in pair["months"]]
    need(len(periods) == len(set(periods)) == len(owned) == len(set(owned))
         and set(periods) == set(owned), "BASELINE_INDEX_AND_PROGRESS_PERIODS_DRIFT")
    return {"raw": raw, "index": index, "progress": progress, "official": set(periods)}


def fixture(stage):
    return {"task_id": TASK, "identity": stage["baseline"]["task_identity"],
            "months": {period: {"keys": count, "commits": list(range(64)), "prespecified_numeric_cases": 2916}
                       for period, count in PERIODS.items()}, "structure_keys": sum(PERIODS.values()),
            "prespecified_numeric_cases": SAMPLES, "sqlite_result_identity": None,
            "result_origin": "PRIVATE_TRANSACTION_FIXTURE_ONLY", "effects": False}


def transaction(ledger, folder, record):
    def changes(ctl, data, records):
        need(ctl == folder / "control" and records == [record], "PRIVATE_EXACT_FIXTURE_ONLY")
        existing = data["index"]["pairs"].get(TASK)
        need(existing is None or existing == record, "PRIVATE_CONFLICTING_REPEAT")
        if existing is None:
            need(axes(data["raw"], ledger) == BEFORE and not set(PERIODS) & data["official"],
                 "PRIVATE_WRONG_144_BASELINE")
        return ledger.changes(ctl, deepcopy(data), records)
    publish = FunctionType(ledger.commit.__code__, ledger.commit.__globals__ | {"changes": changes})
    publish.__kwdefaults__ = ledger.commit.__kwdefaults__
    return publish


def hashes(ledger, values):
    return {name: ledger.sha(body) for name, body in values.items()}


def write_copy(ledger, folder, raw):
    ctl = folder / "control"
    ctl.mkdir(parents=True)
    for name, data in raw.items():
        ledger.durable(ctl / name, data)


def verify_after(ledger, raw_before, raw_after, record):
    after = snapshot(raw_after, ledger)
    need(axes(raw_after, ledger) == AFTER and after["index"]["pairs"][TASK] == record, "PRIVATE_146_RECEIPT_DRIFT")
    need(raw_after[ledger.EVENTS].startswith(raw_before[ledger.EVENTS]), "OLD_EVENT_PREFIX_REWRITTEN")
    suffix = raw_after[ledger.EVENTS][len(raw_before[ledger.EVENTS]):].splitlines()
    event, = [json.loads(line) for line in suffix]
    need(event["event"] == ledger.EVENT and event["task_id"] == TASK and event["periods"] == list(PERIODS)
         and (event["added_keys"], event["accepted_keys"], event["prespecified_numeric_cases"]) == (1056726, 57716226, 5832),
         "PRIVATE_EXACT_ONE_FISCAL_EVENT_REQUIRED")
    old, new = (json.loads(raw[ledger.PROGRESS]) for raw in (raw_before, raw_after))
    need({key: value for key, value in old.items() if key not in {ledger.AXIS, "at"}} ==
         {key: value for key, value in new.items() if key not in {ledger.AXIS, "at"}}, "PRIVATE_UNRELATED_AXIS_CHANGED")
    old_pairs = json.loads(raw_before[ledger.INDEX])["pairs"]
    need({key: value for key, value in after["index"]["pairs"].items() if key != TASK} == old_pairs,
         "PRIVATE_OLD_FISCAL_INDEX_REWRITTEN")
    return after


def crash(folder, boundary, ledger, stage):
    need(folder.is_relative_to(HERE) and folder.parent.name.startswith("private-wave35-journal-")
         and folder.resolve() == folder, "PRIVATE_CRASH_SCOPE_REQUIRED")
    io_fence(folder)
    ctl, journal = folder / "control", folder / "journal"
    record = fixture(stage)
    before = snapshot(books(ctl, ledger), ledger)
    need(boundary in {ledger.EVENTS, ledger.PROGRESS} and os.getpid() == os.getpgid(0), "PRIVATE_ISOLATED_CHILD_REQUIRED")
    with ledger.writer(journal):
        def stop(label):
            if label == boundary:
                ledger.durable(folder / "CUT.json", ledger.wire({"pid": os.getpid(), "boundary": label}))
                os.kill(os.getpid(), signal.SIGKILL)
        transaction(ledger, folder, record)(ctl, journal, before, [record], before_replace=stop)
    raise ValueError("PRIVATE_CRASH_BOUNDARY_NOT_REACHED")


def main(ledger, stage):
    directory = Path(mkdtemp(prefix="private-wave35-journal-", dir=HERE))
    io_fence(directory)
    refs = stage["baseline"]["fiscal_transaction_files"]
    raw = {name: ledger.read(Path(ref["path"])) for name, ref in refs.items()}
    need(hashes(ledger, raw) == {name: ref["sha256"] for name, ref in refs.items()} and axes(raw, ledger) == BEFORE,
         "LIVE_OFFICIAL_144_SNAPSHOT_REQUIRED")
    record = fixture(stage)
    normal, findings = directory / "normal", {}
    write_copy(ledger, normal, raw)
    with ledger.writer(normal / "journal"):
        ctl = normal / "control"
        publish = transaction(ledger, normal, record)
        added = publish(ctl, normal / "journal", snapshot(books(ctl, ledger), ledger), [record])
        produced = books(ctl, ledger)
        after = verify_after(ledger, raw, produced, record)
        need(added == [TASK] and publish(ctl, normal / "journal", after, [record]) == []
             and books(ctl, ledger) == produced, "PRIVATE_DUPLICATE_CHANGED_BOOKS")
    findings["normal"] = {"added": added, "duplicate_added": [], "totals": list(AFTER), "other_axes_preserved": True}
    for label, boundary in (("event", ledger.EVENTS), ("progress", ledger.PROGRESS), ("foreign", ledger.PROGRESS)):
        folder = directory / label
        write_copy(ledger, folder, raw)
        ctl, journal = folder / "control", folder / "journal"
        child = subprocess.run([sys.executable, "-I", "-B", str(ENTRY), "crash", str(folder), boundary],
                               capture_output=True, start_new_session=True, check=False, timeout=35)
        need(child.returncode == -signal.SIGKILL, "PRIVATE_CHILD_DID_NOT_CRASH:" + child.stderr.decode()[-3000:])
        cut = json.loads((folder / "CUT.json").read_bytes())
        active = journal / "active.json"
        marker = json.loads(active.read_bytes())
        partial = marker["before"] | {name: marker["after"][name] for name in ledger.NAMES[:ledger.NAMES.index(boundary)]}
        need(marker["before"] == hashes(ledger, raw) and marker["tasks"] == [TASK] and cut["boundary"] == boundary
             and hashes(ledger, books(ctl, ledger)) == partial, "PRIVATE_CRASH_PARTIAL_STATE_DRIFT")
        with ledger.writer(journal):
            if label == "foreign":
                path, replaced = ctl / ledger.PROGRESS, ctl / "edited"
                ledger.durable(replaced, ledger.read(path) + b" ")
                os.replace(replaced, path)
                edited = books(ctl, ledger)
                try:
                    ledger.recover(ctl, journal)
                except ValueError as error:
                    need(str(error) == "OFFICIAL_EXPORT_RECOVERY_CONFLICT", "WRONG_PRIVATE_RECOVERY_REASON")
                else:
                    raise AssertionError("foreign private edit was overwritten")
                need(books(ctl, ledger) == edited and json.loads(active.read_bytes()) == marker,
                     "FOREIGN_BOOKS_CHANGED_WHILE_REFUSING_RECOVERY")
                findings[label] = {"actual_native_exit": child.returncode, "pid": cut["pid"],
                                   "recovery_refused": "OFFICIAL_EXPORT_RECOVERY_CONFLICT", "modified_copy_preserved": True}
            else:
                recovered = ledger.recover(ctl, journal)
                contents = books(ctl, ledger)
                state = verify_after(ledger, raw, contents, record)
                repeat = transaction(ledger, folder, record)(ctl, journal, state, [record])
                need(recovered == [TASK] and repeat == [] and contents == books(ctl, ledger) and not active.exists(),
                     "ORIGINAL_PRIVATE_RECOVERY_OR_REPLAY_CHANGED_BOOKS")
                findings[label] = {"actual_native_exit": child.returncode, "pid": cut["pid"], "boundary": boundary,
                                   "recovered": recovered, "duplicate_added": repeat, "totals": list(AFTER), "other_axes_preserved": True}
    need(all(fingerprint(Path(ref["path"])) == ref for ref in refs.values()), "LIVE_FORMAL_BOOKS_MOVED_DURING_TEST")
    print(json.dumps({"status": "WAVE35_PRIVATE_ORIGINAL_THREE_BOOK_TRANSACTION_AND_RECOVERY_PASSED",
                      "input_official": list(BEFORE), "private_after": list(AFTER), "added_keys": sum(PERIODS.values()),
                      "fixed_samples_contract": 5832, "fixtures": str(directory), "cases": findings,
                      "original_writer": fingerprint(ORIGINAL / "ledger.py"), "original_evidence": fingerprint(ORIGINAL / "evidence.py"),
                      "official_books_unchanged": True, "formal_written": False, "production_lock_opened": False},
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "PRIVATE_ISOLATED_RUNTIME_REQUIRED")
    load("evidence", ORIGINAL / "evidence.py", EVIDENCE_SHA)
    ledger = load("_wave31_original_fiscal_ledger", ORIGINAL / "ledger.py", LEDGER_SHA)
    stage = stage_contract()
    if sys.argv[1:2] == ["crash"]:
        crash(Path(sys.argv[2]), sys.argv[3], ledger, stage)
    else:
        main(ledger, stage)
