"""Exact 114563 scope and original binding for the isolated continuation."""
from pathlib import Path
import json
import subprocess
import sys

WORK = Path(__file__).resolve().parent
sys.path.insert(0, str(WORK.parent))
import resume_price265 as prior

E = prior.evidence
SCOPE = prior.ORIGINAL
NATIVE = 114563
RUN = WORK / "2010_03_114563"
OLD = SCOPE / "runs" / str(NATIVE)
OUT = RUN / "runs" / str(NATIVE)
LEDGER = prior.FACTOR / "中控/新中控接手_2026-12-01"
AXIS = "PRICE265_formal_axis_current"
EVENT = "PRICE265_COMPLETE_BUCKETYEAR_ACCEPTED_V1"


def configure(native):
    assert native == NATIVE
    prior.NATIVE, prior.RUN = native, RUN
    return RUN


def context():
    E.g.release()
    item, = (r for r in prior.read(prior.GENERIC / "PLAN.json")["scopes"]
             if r["year"] == prior.YEAR and r["bucket"] == prior.BUCKET)
    return E.verify_expected(item)


def read_ledger():
    progress = LEDGER / "阶段进度百分比_当前.json"
    events = LEDGER / "验收记录.jsonl"
    fiscal = LEDGER / "自动财报162阶段验收索引_v1.json"
    paths = (progress, events, fiscal)
    before = [prior.pin(p) for p in paths]
    accepted = prior.read(progress).get(AXIS, {}).get("accepted_scopes", {})
    rows = [json.loads(line) for line in events.read_bytes().splitlines()]
    bucket_events = [r["scope_id"] for r in rows if r.get("event") == EVENT]
    assert len(bucket_events) == len(set(bucket_events)) and set(bucket_events) == set(accepted)
    assert prior.SCOPE_ID not in accepted, "BUCKET_ALREADY_FORMALLY_POSTED"
    direct = [r for r in rows
              if str(NATIVE) in {str(r.get(k)) for k in ("native", "native_id", "security_id", "native_security_id")}
              and ("PRICE265" in str(r.get("event", "")) or "PRICE265" in str(r.get("family", "")))]
    assert not direct, "TARGET_IN_FORMAL_TECHNICAL_EVENT"
    assert before == [prior.pin(p) for p in paths], "OFFICIAL_FILES_CHANGED_DURING_READ"
    return dict(source_pins=before, bucket_year_already_posted=False,
                formal_bucket_years=len(accepted), direct_native_events=0)


def validate_owners():
    assert not (OLD / "READY.json").exists() and not (OLD / str(NATIVE) / "READY.json").exists()
    assert not (SCOPE / f"CHECK_{NATIVE}.json").exists()
    for wave in ("wave2", "wave3"):
        assert not (WORK.parent / wave / RUN.name / "runs" / str(NATIVE)).exists()
    ps = subprocess.check_output(["ps", "-axww", "-o", "pid=,command="], text=True)
    assert not any(str(SCOPE / "recover.py") in line and str(NATIVE) in line
                   for line in ps.splitlines()), "OLD_NATIVE_PROCESS_PRESENT"
    return read_ledger()


def check_manifest(native):
    configure(native)
    preflight = prior.read(RUN / "PREFLIGHT.json")
    assert preflight["native"] == native and preflight["scope"] == prior.SCOPE_ID
    for ref in preflight["original_controls"] + [preflight["generic_release"], preflight["recover_entry"]]:
        assert prior.pin(Path(ref["path"])) == ref
    production = E.g.bound("adapter", SCOPE)
    _, _, _, _, req, _, _, targets = production.basis(native)
    assert req["input_manifest_sha256"] == preflight["production_binding"]
    assert targets == {native: preflight["target_days"]}
    assert req["target_sha256"] == preflight["schedule_sha256"]
    assert req["component_keys"] == preflight["component_keys"]
    assert req["rss_cap"] == prior.CAP and req["threads"] == 2
    return preflight
