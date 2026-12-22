"""Reexercise the 136-to-138 book shape using an existing private writer result."""
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
from types import SimpleNamespace
import sys

HERE = Path(__file__).resolve().parent
spec = spec_from_file_location("_capacity_check", HERE / "check.py")
Check = module_from_spec(spec)
spec.loader.exec_module(Check)
old = Check.load(Check.OLD_ENTRY, "8f1217915168c46e8b1e9bacb19bf246115248ae439b4ee0a09056819ce27cc2",
                 "_c140_private_boundaries")
sys.addaudithook(old.safe_io)
sys.addaudithook(Check.audit)
adoption = Check.LANES / "fiscal/wave31_next_frozen_readonly_candidate/adoption_candidate"
fixture = adoption / "private-138-journal-6o8xgqjq/normal/control"
index, events, progress = "自动财报162阶段验收索引_v1.json", "验收记录.jsonl", "阶段进度百分比_当前.json"
names = (index, events, progress)
before = {name: (HERE / "joint_136_baseline" / name).read_bytes() for name in names}
after = {name: (fixture / name).read_bytes() for name in names}
task = "fiscal162.202105.202106"
gate = SimpleNamespace(C=SimpleNamespace(INDEX=index, EVENTS=events, PROGRESS=progress, AXIS="FISCAL162_formal_axis_current"),
                       Q=SimpleNamespace(F31_SCOPE=task))
event = json.loads(after[events].rstrip().split(b"\n")[-1])
Check.validate_138(gate, before, {"event": event}, after, fixture / index)
tests = {"private_original_writer_normal": "PASSED"}


def rewrite(key, update):
    data = json.loads(after[key])
    update(data)
    return (json.dumps(data, ensure_ascii=False, indent=2) + "\n").encode()


def rotate_prior_months(data):
    months = data[gate.C.AXIS]["accepted_periods"]
    months[0], months[1] = months[1], months[0]


cases = (
    ("foreign_extra_event", after | {events: after[events] + b"{}\n"}, "ONLY_EXACT_WAVE31_EVENT_APPEND_ALLOWED"),
    ("changed_prior_index", after | {index: rewrite(index, lambda data: data["pairs"].pop("fiscal162.202103.202104"))},
     "ONLY_EXACT_WAVE31_INDEX_RECORD_ALLOWED"),
    ("daily_axis_drift", after | {progress: rewrite(progress, lambda data:
     data["OTHER39_daily6_formal_axis_current"].update(accepted_bucket_years=909))}, "NON_FISCAL_PROGRESS_CHANGED"),
    ("historical_period_reorder", after | {progress: rewrite(progress, rotate_prior_months)},
     "ONLY_EXACT_WAVE31_PROGRESS_APPEND_ALLOWED"),
    ("written_index_wrong_location", after | {progress: rewrite(progress, lambda data:
     data[gate.C.AXIS].update(latest_receipt=str(fixture / "wrong.json")))}, "ONLY_EXACT_WAVE31_PROGRESS_APPEND_ALLOWED"),
)
for name, candidate, expected in cases:
    try:
        Check.validate_138(gate, before, {"event": event}, candidate, fixture / index)
    except ValueError as issue:
        Check.need(str(issue) == expected, "WRONG_PRIVATE_BOUNDARY:" + name)
        tests[name] = str(issue)
    else:
        raise ValueError("PRIVATE_BOUNDARY_ADMITTED:" + name)
print(json.dumps({"status": "PRIVATE_METADATA_BOUNDARIES_PASSED", "tests": tests, "private_original_writer_fixture": str(fixture),
                  "actual_native_custody": False, "formal_credit": 0}, ensure_ascii=False, indent=2))
