"""Frozen Day10/2024 and Month43/2019 production metadata and owner binding."""
from hashlib import sha256
import json
from pathlib import Path
import stat
import sys
from types import FunctionType

HERE = Path(__file__).resolve().parent
WAVE = HERE.parent
MONTHLY = WAVE.parent
LANES = MONTHLY.parent
ROOT = LANES.parents[2]
sys.path.insert(0, str(MONTHLY / "wave17"))
from pair_parent import PY, REAL_LOCK, checked, load, need, pin, read

DAY, MONTH = "other39-daily6.10.2024", "month61.43.2019"
PAIR = [DAY, MONTH]
ISSUER = "REF_REDACTED"
FHOME = LANES / "fiscal/after_fiscal142_next_frozen_candidate/managed_candidate/attempt-001"
FBOARD, FRUN = FHOME / "controller_launch", FHOME / "run-001"
BRANCHES = HERE / "branches"
DAY_OWNER = ROOT / "因子研究与量化选股/V1.2全量验收/daily6_after_cross128_10_2024"
MONTH_OWNER = BRANCHES / MONTH
DAY_OUT = DAY_OWNER / "outputs/real_first"
DAY_RESULT, CLAIM = HERE / "NATIVE_RESULT.json", HERE / "PAIR_ISSUED.json"
FROZEN = ROOT / "因子研究与量化选股/Goal接手推进_2026-12-03/other6_full_history_preparation_v1" / DAY / "execution_v1"
W24 = MONTHLY / "wave24/coordinator.py"
W28 = MONTHLY / "wave28"
OLD = WAVE.with_name("next_after_day907_month665_candidate") / "managed_candidate/controller_wiring_recovery_candidate"
OLD_RELEASE = "982c777cdd37590bb4bc0d8dcd4b70856ffcc835d063a576283d352519271e8b"
CAPS = {"rss": 3 << 30, "threads": 4, "output_bytes": 128 << 20, "disk_reserve": 8 << 30}
PREVIEWS = {"queue_scan": "QUEUE_SCAN.json", "daily_preflight": "DAILY_PREFLIGHT.json",
            "month_preflight": "MONTH_PREFLIGHT.json"}
DEFAULT_READBACK = WAVE / "readback-002"
BOARD_PROOF = WAVE / "ACTUAL_DAY10_BOARD_002.json"
BOARD_SHA = "5ace64b9f04266f65a974ee293812c354f376a1fef879409ce27bb2b96317387"
CODE = ("contract.py", "controller.py", "native.py", "month_adapter.py", "release.py",
        "fiscal_gate.py", "preflight_candidate.py", "prepare_pair.py", "derive.py")


def rebind(fn, **values):
    return FunctionType(fn.__code__, fn.__globals__ | values, fn.__name__, fn.__defaults__, fn.__closure__)


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def read_pin(ref):
    return read(checked(ref))


def pinned(path, sha):
    ref = pin(path)
    need(ref["sha256"] == sha, "SOURCE_OR_SIGNED_RECEIPT_DRIFT:" + path.name)
    return ref


def lock_stat(path):
    info = path.lstat()
    need(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and path.resolve() == path, "LOCK_PATH_OR_FILE_TYPE")
    return {"path": str(path), "device": info.st_dev, "inode": info.st_ino}


def preview_inputs(directory=DEFAULT_READBACK):
    need(directory.parent == WAVE and directory.name.startswith("readback-") and directory.resolve() == directory,
         "EXACT_PAIR_CANDIDATE_PREVIEW_PATH")
    refs = {key: pin(directory / filename) for key, filename in PREVIEWS.items()}
    daily, monthly, queue = [read_pin(refs[key]) for key in ("daily_preflight", "month_preflight", "queue_scan")]
    need(daily["queue"] == monthly["queue"] == refs["queue_scan"]
         and (daily["scope"], monthly["scope"], queue["daily"]["first_unposted"],
              queue["daily"]["original_first_ordinal"], queue["monthly"]["unowned_in_frozen_order"][0]) ==
         (DAY, MONTH, DAY, 206, MONTH)
         and queue["daily"]["pending"][0]["state"] == "NO_FOUND_OWNER_CONTROL_OR_WORKER"
         and not queue["monthly"]["retained"]["read_only_adoption_candidates"]
         and daily["input_permission_passed"] and monthly["admission"]["body_open_count"] == 0
         and daily["three_books_unchanged"] is True and monthly["three_books_unchanged"] is True
         and monthly["owner_evidence"]["status"] == "FROZEN_RELEASED_UNOWNED"
         and monthly["owner_evidence"]["old_paths"] == []
         and monthly["owner_evidence"]["wave_scope_directories"] == []
         and monthly["owner_evidence"]["exact_scope_processes"] == [],
         "EXACT_OLD_READ_ONLY_FROZEN_QUEUE_AND_PLANS_REQUIRED")
    return refs, daily, monthly, queue


def shape(m, node):
    need(m["scope"] == node["task"]["id"] == MONTH and node["task"]["max_attempts"] == 1
         and node["task"]["resume_policy"] == "checkpoint"
         and Path(m["owner"]) / "native_state" == Path(m["state"])
         and Path(m["owner"]) / "runs" / MONTH == Path(m["output"]),
         "MONTH43_FROZEN_OWNER_CONTRACT")
    for key, role in (("command", "compute"), ("check_command", "check")):
        argv = node["task"][key]
        need(len(argv) == 7 and argv[:3] == [str(PY), "-B", "-u"] and argv[-3:] == [m["owner"], role, MONTH],
             "MONTH43_EXACT_A_B_ORIGINAL_TAIL:" + role)


def build_case(live, stage_ref=None):
    directory = Path(live["queue_directory"])
    refs, daily, monthly, queue = preview_inputs(directory)
    need(queue["formal_three_books"] == live["queue_baseline_books"], "QUEUE_SCAN_REQUIRES_ACTUAL_142_911_669_PROOF")
    if "previews" in live:
        need(refs == live["previews"], "STAGED_EXACT_QUEUE_AND_PLAN_PINS_CHANGED")
    ctrl = read_pin(monthly["control"])
    m = ctrl["month"]
    plan, ready = read_pin(daily["original_version_plan"]), read_pin(pin(FROZEN / "READY.json"))
    node = read_pin(m["node"])
    year = read_pin(m["year_readset"])
    shape(m, node)
    expect = daily["frozen"]
    need(ready["first_bucket_plan"] == daily["original_version_plan"] and ready["sample_plan"] == daily["sample_plan"]
         and expect["cache"] == plan["parts"] and plan["projected_raw_archive_bytes"] == 0
         and (expect["keys"], expect["samples"], expect["frame_count"]) == (61032, 72, 1184)
         and expect["planned_input_bytes"] <= expect["caps"]["logical_input_bytes"]
         and ctrl["installed"] == daily["original_plan"]["installed"]
         and ctrl["shared_lock_path"] == live["shared_lock"]["path"] == str(REAL_LOCK)
         and (m["keys"], m["samples"], year["scope"], year["frozen_B_states"]) ==
         (25315, 1464, MONTH, monthly["frozen_B"]), "EXACT_DAY10_MONTH43_SLICE_AND_B_COUNT")
    separate = set(ref["path"] for ref in expect["cache"])
    need(separate.isdisjoint(ref["path"] for ref in year["prepared_payloads"]), "PAIR_CACHE_OVERLAP")
    original_release = pinned(OLD / "RECOVERY_RELEASE.json", OLD_RELEASE)
    original_parent = pinned(W24, "61f00305ce9ce71e0108dd52766cb83550b363f2bba3c080a9beec23e9c632b1")
    board_check = pinned(BOARD_PROOF, BOARD_SHA)
    board = read_pin(board_check)
    need(board["proposed_production_owner"] == str(DAY_OWNER) and board["proposed_output"] == str(DAY_OUT)
         and DAY_OWNER.parent == Path(board["original_BOARD"]) / "V1.2全量验收"
         and board["plan"] == daily["original_version_plan"] and board["quote_payload_opened"] is False and board["owner_absent"] is True
         and (board["frames"], board["declared_input_bytes"], board["input_cap"]) == (1184, 80524855, 100663296)
         and board["qualification_roster"]["bytes"] == board["mask_cap"] == 24145827,
         "ORIGINAL_DAILY10_BOARD_OWNER_OR_BUDGET_MISMATCH")
    month_adapter = pinned(MONTHLY / "wave7/entry.py", "3f2c46aa00517dff5ba421d986e5314bddc5e9f5936baf30095be302aadd8e08")
    daily_node, = read_pin(daily["original_plan"]["original"]["config"])["tasks"]
    need((daily_node["id"], daily_node["resume_policy"], daily_node["max_attempts"]) == (DAY, "fresh_only", 1),
         "EXACT_DAILY_FRESH_NODE_REQUIRED")
    sources = refs | {"pair_live_custody": pin(WAVE / "custody.py"), "pair_predecessor_release": original_release,
                      "original_parent_source": original_parent,
                      "month_control": monthly["control"], "month_readset": m["year_readset"],
                      "daily_hook_engine": pin(LANES / "daily6/wave8/pair_day52.py"),
                      "daily_source": daily["source_programs"][-1], "month_adapter_engine": month_adapter,
                      "month_original_preview_adapter": monthly["adapter_source"], "daily_board_model": board_check,
                      "daily_frozen_plan": daily["original_version_plan"], "daily_sample": daily["sample_plan"]}
    bound_queue = queue | {"fiscal144": live["fiscal"]["final"], "formal_three_books": live["books"]}
    d = dict(scope=DAY, owner=str(DAY_OWNER), state=str(DAY_OWNER / "state"), output=str(DAY_OUT),
             private_lock=str(DAY_OWNER / "state/scheduler.lock"), launcher=pin(HERE / "native.py"), keys=61032, samples=72)
    m = m | {"owner": str(MONTH_OWNER), "state": str(MONTH_OWNER / "native_state"),
             "output": str(MONTH_OWNER / "runs" / MONTH)}
    case = dict(pair=PAIR, daily=d, month=m, installed=ctrl["installed"], receipt_code=ctrl["receipt_code"],
                shared_lock=live["shared_lock"], resource_group=CAPS)
    digest = sha256(encode({"contract": case, "inputs": sources, "upstream": live,
                            "code": [pin(HERE / n) for n in CODE]})).hexdigest()
    if stage_ref is not None:
        sources["custody"] = stage_ref
    return case, digest, sources, expect["input_refs"], daily_node["inputs"], (
        year["prepared_payloads"] + year["public_references"] + year["B_payloads"]), node, bound_queue


def contract():
    stage = HERE / "PREDECESSORS.json"
    ref = pin(stage)
    return build_case(read_pin(ref), ref)
