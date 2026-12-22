"""Pinned wave29 inputs and fixed production paths."""
import hashlib
import json
from pathlib import Path
import stat
import sys
from types import FunctionType

HERE = Path(__file__).resolve().parent
WAVE = HERE.parent
MONTHLY = HERE.parents[2]
LANES = MONTHLY.parent
ROOT = LANES.parents[2]
sys.path.insert(0, str(MONTHLY / "wave17"))
from pair_parent import PY, REAL_LOCK, checked, load, need, pin, read

DAY, MONTH = "other39-daily6.05.2024", "month61.29.2019"
PAIR = [DAY, MONTH]
FISCAL = "fiscal162.202103.202104"
PERIODS = ["202103", "202104"]
ISSUER = "REF_REDACTED"
FHOME = LANES / "fiscal/wave30_202103_202104_readonly_candidate/managed_candidate/attempt-001"
FBOARD = FHOME / "controller_launch"
FRUN = FHOME / "run-001"
BRANCHES = HERE / "branches"
DAY_OWNER = ROOT / "因子研究与量化选股/V1.2全量验收/daily6_after_cross064_05_2024_retry002"
MONTH_OWNER = BRANCHES / MONTH
DAY_OUT = DAY_OWNER / "outputs/real_first"
DAY_RESULT = HERE / "NATIVE_RESULT.json"
CLAIM = HERE / "PAIR_ISSUED.json"
FROZEN = ROOT / "因子研究与量化选股/Goal接手推进_2026-12-03/other6_full_history_preparation_v1" / DAY / "execution_v1"
W28 = MONTHLY / "wave28"
W24 = MONTHLY / "wave24/coordinator.py"
SOURCE_HASH = "f8aef104a565c2405ef3b51b44f077398dba4060b8be1b26c2f6afc28d036374"
CODE = ("contract.py", "fiscal_gate.py", "controller.py", "native.py", "month_adapter.py", "build_recovery.py", "prepare_pair.py", "preflight_candidate.py", "live_queue.py", "release.py", "scope_preview.py", "recovery_gate.py")


def rebind(fn, **values):
    return FunctionType(fn.__code__, fn.__globals__ | values, fn.__name__,
                        fn.__defaults__, fn.__closure__)


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def read_pin(ref):
    return read(checked(ref))


def lock_stat(path):
    info = path.lstat()
    need(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and path.resolve() == path,
         "LOCK_PATH_OR_FILE_TYPE")
    return {"path": str(path), "device": info.st_dev, "inode": info.st_ino}


def contract():
    result_ref = pin(HERE / "PAIR_INPUTS.json")
    need(Path(result_ref["path"]) == HERE / "PAIR_INPUTS.json", "EXACT_DAY05_MONTH29_PAIR_INPUTS")
    result = read_pin(result_ref)
    need(result["pair"] == PAIR and result["source_controller"] == ISSUER,
         "EXACT_WAVE29_SCOPE")
    daily, monthly, queue, prior = [
        read_pin(result[k]) for k in ("daily", "monthly", "queue_scan", "original_pair_release")
    ]
    need((daily["scope"], monthly["scope"]) == (DAY, MONTH)
         and queue["daily"]["first_unposted"] == DAY
         and queue["monthly"]["unowned_in_frozen_order"][0] == MONTH,
         "WAVE29_FROZEN_QUEUE_DRIFT")
    for source_ref in prior["files"].values():
        checked(source_ref)
    obs = result["fiscal"]
    for source_ref in obs["refs"].values():
        checked(source_ref)
    day_plan = read_pin(daily["original_version_plan"])
    ready_ref = pin(FROZEN / "READY.json")
    ready = read_pin(ready_ref)
    frozen = daily["frozen"]
    need(ready["first_bucket_plan"] == daily["original_version_plan"]
         and ready["sample_plan"] == daily["sample_plan"]
         and (frozen["keys"], frozen["samples"], frozen["frame_count"]) == (59868, 72, 1233)
         and frozen["cache"] == day_plan["parts"] and day_plan["projected_raw_archive_bytes"] == 0,
         "DAILY_FROZEN_PLAN_DRIFT")
    preview = daily["original_plan"]["original"]
    exact = preview["dry_runs"]["exact_registry"]
    need(read_pin(exact["exit"])["native_exit"] == 0
         and read_pin(preview["dry_runs"]["legacy_registry"]["exit"])["native_exit"] == 2
         and daily["original_plan"]["installed_exit"]["exit"] == 0
         and read_pin(daily["original_plan"]["installed_exit"]["stdout"])["tasks"] == exact["body"]["tasks"],
         "DAILY_ORIGINAL_DRY_RUN_DRIFT")
    node, = read_pin(preview["config"])["tasks"]
    need((node["id"], node["resume_policy"], node["max_attempts"]) == (DAY, "fresh_only", 1),
         "DAILY_FRESH_SCOPE")
    control = read_pin(monthly["control"])
    old = control["month"]
    month_node, year = read_pin(old["node"]), read_pin(old["year_readset"])
    need((old["scope"], old["keys"], old["samples"]) == (MONTH, 26169, 1464)
         and year["scope"] == MONTH and year["frozen_B_states"] == monthly["frozen_B"]
         and control["installed"] == daily["original_plan"]["installed"]
         and control["shared_lock_path"] == obs["shared_lock"]["path"] == str(REAL_LOCK)
         and month_node["task"]["id"] == MONTH and month_node["task"]["max_attempts"] == 1
         and month_node["task"]["resume_policy"] == "checkpoint",
         "MONTH_FROZEN_PLAN_DRIFT")
    month_inputs = year["prepared_payloads"] + year["public_references"] + year["B_payloads"]
    need(set(ref["path"] for ref in frozen["cache"]).isdisjoint(
         ref["path"] for ref in year["prepared_payloads"]), "PAIR_CACHE_OVERLAP")
    d = dict(scope=DAY, owner=str(DAY_OWNER), state=str(DAY_OWNER / "state"),
             output=str(DAY_OUT), private_lock=str(DAY_OWNER / "state/scheduler.lock"),
             launcher=pin(HERE / "native.py"), keys=59868, samples=72)
    m = old | dict(owner=str(MONTH_OWNER), state=str(MONTH_OWNER / "native_state"),
                   output=str(MONTH_OWNER / "runs" / MONTH))
    sources = {"new_pair": result_ref, "wave30_launcher": result["wave30_launcher"], "custody": result["custody"], "daily_preflight": result["daily"], "month_preflight": result["monthly"],
               "queue": result["queue_scan"], "previous_controller": result["original_pair_release"],
               "previous_pair_result": queue["daily"]["previous_pair"], "daily_plan": ready["first_bucket_plan"],
               "daily_sample": ready["sample_plan"], "daily_ready": ready_ref, "month_node": old["node"],
               "month_readset": old["year_readset"], "month_control": monthly["control"],
               "daily_hook_engine": pin(LANES / "daily6/wave8/pair_day52.py"),
               "daily_source": daily["source_programs"][-1],
               "month_adapter_engine": pin(MONTHLY / "wave7/entry.py"),
               "fiscal_handoff": pin(FHOME.parents[1] / "adoption_candidate/FORMAL_ACCEPTANCE.json"), **obs["refs"]}
    for ref in (sources["wave30_launcher"], sources["previous_pair_result"], *daily["source_programs"], *node["inputs"], ready["sample_plan"]):
        checked(ref)
    c = dict(pair=PAIR, daily=d, month=m, installed=control["installed"], receipt_code=control["receipt_code"],
             shared_lock=obs["shared_lock"], resource_group=result["resources"])
    digest = hashlib.sha256(encode({"contract": c, "inputs": sources, "code": [pin(HERE / n) for n in CODE]})).hexdigest()
    return c, digest, sources, frozen["input_refs"], node["inputs"], month_inputs, month_node, queue
