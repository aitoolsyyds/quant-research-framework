"""Read the original fiscal A/B, same-inode release and official transaction evidence."""

from dataclasses import dataclass
import json
from pathlib import Path
import sys


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import stage_gate as stage


P, native = stage.P, stage.original
LANES = stage.OWNER.parents[1]
FISCAL21 = LANES / "fiscal/wave21/controller_candidate"
CONTROL = P.FACTOR / "中控/新中控接手_2026-12-01"
INDEX_NAME = "自动财报162阶段验收索引_v1.json"
PROGRESS_NAME = "阶段进度百分比_当前.json"
EVENTS_NAME = "验收记录.jsonl"
EVENT = "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1"
FIELDS = ("path", "device", "inode")
FISCAL_SCOPE = "fiscal162.201908.201909"


@dataclass(frozen=True)
class Contract:
    work: Path
    adopter: Path
    entry: Path
    order: Path
    months: dict
    totals: tuple
    review_status: str

    @property
    def scope(self):
        return "fiscal162." + ".".join(self.months)

    @property
    def keys(self):
        return sum(self.months.values())


WAVE21_WORK = FISCAL21 / "production_candidate_resume_002"
WAVE21 = Contract(WAVE21_WORK, FISCAL21, FISCAL21 / "wave21_run.py",
                  WAVE21_WORK / "CONTROLLER_ORDER.json",
                  {"201908": 388800, "201909": 389448}, (118, 45401796),
                  "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE21_EVIDENCE")


def need(value, reason):
    if not value:
        raise ValueError(reason)


def checked(ref, path):
    need(ref == P.pin(stage.canonical(path)), f"EXACT_FISCAL_RECEIPT_REQUIRED:{path.name}")
    return P.read(path)


def exit_zero(value):
    return type(value) is int and value == 0


def same_inode(row):
    return {k: row[k] for k in FIELDS}


def fiscal_native(contract, shared):
    home, board, run = contract.work, contract.work / "controller_launch", contract.work / "run-001"
    wait_path = board / "WAIT.json"
    if not wait_path.is_file():
        raise native.Pending("WAITING_FOR_FISCAL_WAVE21_ACTUAL_PARENT_WAIT")
    wait_ref = P.pin(stage.canonical(wait_path))
    wait = P.read(wait_path)
    need(wait["scope"] == contract.scope and wait["source"] == "ACTUAL_PARENT_WAIT", "OLD_OR_FALSE_FISCAL_PARENT_WAIT")
    need(exit_zero(wait["native_exit"]), "FISCAL_ACTUAL_PARENT_FAILED_PRESERVE_ATTEMPT")
    release_path = board / "SAME_INODE_RELEASE.json"
    if not release_path.is_file():
        raise native.Pending("WAITING_FOR_FISCAL_WAVE21_EXCLUSIVE_SAME_INODE_CLOSE")
    release_ref = P.pin(stage.canonical(release_path))
    release = P.read(release_path)
    launch = checked(wait["launch"], board / "LAUNCH.json")
    for label in ("stdout", "stderr"):
        need(wait[label] == P.pin(stage.canonical(board / f"native.{label}")), "FISCAL_PARENT_OUTPUT_PATH_DRIFT")
    admitted = P.read(stage.canonical(run / "admission.json"))
    staged = checked(launch["staged"], home / "STAGING.json")
    order = checked(launch["order"], contract.order)
    proof_ref = P.pin(stage.canonical(home / "VERIFICATION.json"))
    proof = P.read(Path(proof_ref["path"]))
    need(launch["scope"] == staged["scope"] == order["scope"] == proof["scope"] == contract.scope
         and launch["source"] == "ACTUAL_CHILD_LAUNCH" and launch["pid"] == wait["pid"] == admitted["pid"]
         and launch["identity"] == admitted["parent_identity"]
         and launch["argv"] == [str(P.ROOT / ".venv-qlib/bin/python"), "-B", "-u", str(contract.entry), "run",
                                launch["staged"]["sha256"], launch["order"]["sha256"]]
         and admitted["staged"] == launch["staged"] == proof["staged"]
         and launch["order"] == admitted["predecessors"]["controller_order_receipt"],
         "FISCAL_ACTUAL_LAUNCH_ADMISSION_OR_SCOPE_DRIFT")
    need(staged["shared_lock"] == order["shared_lock"] == proof["shared_lock"] == same_inode(release) == shared
         and (admitted["lock_device"], admitted["lock_inode"]) == (shared["device"], shared["inode"])
         and release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and release["acquired"] is release["closed"] is True
         and release["native_parent_wait"] == wait_ref and release["production_verification"] == proof_ref,
         "FISCAL_ORIGINAL_APPROVED_INODE_OR_RELEASE_DRIFT")
    comparison = checked(proof["check_report"], run / "independent_comparison.json")
    need(proof["status"] == "PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK"
         and proof["verification_published_under_shared_flock"] is True
         and proof["keys"] == contract.keys and proof["prespecified_samples"] == 5832
         and proof["prespecified_differences"] == 0 and comparison["scope"] == contract.scope
         and comparison["results"] == proof["independent_month_reports"]
         and {n: row["keys"] for n, row in comparison["results"].items()} == contract.months
         and all(row["independent_cases"] == 2916 and row["difference_count"] == 0
                 for row in comparison["results"].values())
         and set(proof["native"]) == {"compute", "check"}
         and set(proof["commit_pins"]) == set(contract.months)
         and all(len(rows) == 64 for rows in proof["commit_pins"].values())
         and len(proof["payload_pins"]) == 896, "FISCAL_EXACT_ORIGINAL_INDEPENDENT_B_AND_GRID_REQUIRED")
    pids = {wait["pid"]}
    clocks = [launch["at"], admitted["at"]]
    for phase in ("compute", "check"):
        recorded = proof["native"][phase]
        ended = checked(recorded["wait"], run / f"{phase}.exit.json")
        phase_launch = checked(recorded["launch"], run / f"{phase}.launch.json")
        phase_id = checked(recorded["identity"], run / f"{phase}.identity.json")
        need(exit_zero(recorded["exit_code"]) and exit_zero(ended["exit_code"])
             and ended["source"] == "OWN_SUBPROCESS_WAIT" and ended["launched"] == recorded["launch"]
             and ended["pid"] == phase_launch["pid"] == phase_id["pid"] == recorded["pid"]
             and recorded["ppid"] == phase_id["ppid"] == wait["pid"] and ended["pid"] not in pids
             and recorded["started"] == phase_launch["at"] and recorded["exited"] == ended["at"]
             and (phase_id["inherited_lock_device"], phase_id["inherited_lock_inode"]) ==
                 (shared["device"], shared["inode"]), f"FISCAL_ACTUAL_ORIGINAL_{phase.upper()}_WAIT_REQUIRED")
        pids.add(ended["pid"])
        clocks.extend((recorded["started"], recorded["exited"]))
    clocks.extend((proof["at"], wait["at"], release["acquired_at"], release["closed_at"]))
    ordering = list(map(native.clock, clocks))
    need(ordering == sorted(ordering), "FISCAL_ORIGINAL_PARENT_A_B_RELEASE_TIME_ORDER")
    return dict(wait=wait_ref, launch=wait["launch"], release=release_ref, verification=proof_ref,
                compare=proof["check_report"], phases=proof["native"], closed_at=release["closed_at"],
                pid=wait["pid"])


def formal_snapshot(formal, contract, control, phase):
    index = checked(formal["formal_index"], control / INDEX_NAME)
    progress_ref, events_ref = [P.pin(stage.canonical(control / name)) for name in (PROGRESS_NAME, EVENTS_NAME)]
    progress = P.read(Path(progress_ref["path"]))["FISCAL162_formal_axis_current"]
    events = Path(events_ref["path"]).read_bytes().splitlines()
    matches = [row for line in events if contract.scope.encode() in line
               and (row := json.loads(line)).get("task_id") == contract.scope and row.get("event") == EVENT]
    need(len(matches) == 1, "UNIQUE_FISCAL_FORMAL_EVENT_REQUIRED")
    event = matches[0]
    entry = index["pairs"][contract.scope]
    need((len(set(progress["accepted_periods"])), progress["accepted_keys"]) == contract.totals
         and set(contract.months) <= set(progress["accepted_periods"])
         and event["periods"] == list(contract.months) and event["added_keys"] == contract.keys
         and event["accepted_keys"] == contract.totals[1] and event["prespecified_numeric_cases"] == 5832
         and event["standalone_recovery"] == entry["recovery"]
         and entry["recovery"]["verification"] == phase["verification"]
         and (entry["structure_keys"], entry["prespecified_numeric_cases"]) == (contract.keys, 5832),
         "FISCAL_OFFICIAL_118_BOOKS_OR_EVENT_DRIFT")
    refs = (formal["formal_index"], progress_ref, events_ref)
    need(all(P.pin(Path(ref["path"])) == ref for ref in refs), "FISCAL_OFFICIAL_BOOKS_MOVED_DURING_READ")
    return dict(index=refs[0], progress=refs[1], event_book=refs[2], event_sha256=native.launch.E.digest(event),
                formal_event_at=event["at"])


def verify(shared, contract=WAVE21, control=CONTROL):
    phases = fiscal_native(contract, shared)
    adoption = contract.adopter
    formal_path = adoption / "FORMAL_ACCEPTANCE.json"
    if not formal_path.is_file():
        raise native.Pending("WAITING_FOR_FISCAL_WAVE21_118_MONTH_FORMAL_ACCEPTANCE")
    formal_ref = P.pin(stage.canonical(formal_path))
    formal = P.read(formal_path)
    terminal = checked(formal["actual_native_terminal"], adoption / "NATIVE_TERMINAL_READBACK.json")
    review = checked(formal["original_journal_review"], adoption / "INDEPENDENT_REVIEW.json")
    binding = checked(review["binding"], adoption / "ADOPTION_BINDING.json")
    official_tag = "PASS_FISCAL_" + "_".join(contract.months) + "_OFFICIAL"
    need(formal["status"] == official_tag and formal["scope"] == formal["task"] == terminal["scope"] == contract.scope
         and (formal["official_months"], formal["official_keys"]) == contract.totals
         and (formal["keys_this_pair"], formal["samples_this_pair"]) == (contract.keys, 5832)
         and formal["added"] == [contract.scope] and formal["repeat_added"] == 0
         and terminal["parent_actual_wait"] == phases["wait"] and terminal["original_launch"] == phases["launch"]
         and terminal["release"] == phases["release"] and terminal["production_verification"] == phases["verification"]
         and terminal["native"] == phases["phases"] and terminal["published_under_same_inode"] == shared
         and exit_zero(terminal["parent_exit_code"]) and (terminal["keys"], terminal["fixed_samples"]) == (contract.keys, 5832)
         and review["status"] == contract.review_status and review["scope"] == contract.scope
         and review["original_terminals"] == binding["terminal"] == formal["actual_native_terminal"]
         and review["driver"] == P.pin(adoption / ("wave21_adopt.py" if contract.scope == FISCAL_SCOPE else "wave20_adopt.py"))
         and review["after"] == list(contract.totals) and review["official_added"] == 0
         and binding["task_id"] == contract.scope and binding["scope"] == list(contract.months)
         and binding["frozen_keys"] == contract.keys and binding["verification"] == phases["verification"]
         and (binding["lock_device"], binding["lock_inode"]) == (shared["device"], shared["inode"]),
         "EXACT_FISCAL_FORMAL_NATIVE_REVIEW_BINDING_REQUIRED")
    books = formal_snapshot(formal, contract, control, phases)
    need(native.clock(phases["closed_at"]) <= native.clock(books["formal_event_at"]) <= native.clock(formal["at"])
         and P.pin(formal_path) == formal_ref, "FISCAL_CLOSE_FORMAL_REVIEW_TIME_OR_CONTENT_DRIFT")
    return dict(scope=contract.scope, keys=contract.keys, samples=5832, official_months=contract.totals[0],
                official_keys=contract.totals[1], same_inode=shared, at=formal["at"], official=formal_ref,
                original=phases, review=formal["original_journal_review"], binding=review["binding"], books=books)
