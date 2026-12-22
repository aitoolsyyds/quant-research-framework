"""Rehearse the exact contract and original paired parent using short private processes."""
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory
from types import ModuleType
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import contract as C
import controller as A
import fiscal_gate as G
import native as N
import prepare_pair as P


DONOR = C.MONTHLY / "daily_month_next_after_wave26_board_recovery/managed_pair_candidate/verify_private.py"
DONOR_SHA = "a6a4fa2faeae758164d45ff9683af1b4e507413f99800d1e2bf30c14c9880b84"


def helper():
    raw = DONOR.read_bytes()
    assert sha256(raw).hexdigest() == DONOR_SHA
    text = raw.decode()
    h = ModuleType("_wave27_private_original_daily_month_checks")
    h.__file__ = __file__
    exec(compile(text, str(DONOR), "exec"), vars(h))
    return h


def scope_contract(folder, meta, engine, h):
    folder.mkdir()
    branches = folder / "branches"
    day, month = (branches / scope for scope in C.PAIR)
    branches.mkdir()
    for name in C.CODE:
        shutil.copyfile(HERE / name, folder / name)
    prior_home = folder / "private-fiscal" / "attempt-001"
    fake_formal = h.seal(prior_home.parent / "adoption_candidate/FORMAL_ACCEPTANCE.json", {"fixture": True})
    fake_custody = h.seal(folder / "PREDECESSORS.json", {"fixture": True})
    h.seal(folder / "PAIR_INPUTS.json", {
        "pair": C.PAIR, "source_controller": C.ISSUER, "daily": meta["plans"]["daily"],
        "monthly": meta["plans"]["monthly"], "queue_scan": meta["queue"], "original_pair_release": engine,
        "wave27_launcher": C.pin(P.WAVE27), "custody": fake_custody, "resources": P.CAPS,
        "fiscal": {"shared_lock": meta["shared_lock"], "refs": {"fixture": fake_formal}},
    })
    make = C.rebind(C.contract, HERE=folder, DAY_OWNER=day, DAY_OUT=day / "outputs/real_first",
                    MONTH_OWNER=month, FHOME=prior_home)
    case = make()
    c, digest, sources, *_ = case
    assert c["pair"] == C.PAIR and c["daily"]["owner"] == str(day) and c["month"]["owner"] == str(month)
    assert (c["daily"]["keys"], c["daily"]["samples"], c["month"]["keys"], c["month"]["samples"]) == (69360, 72, 24705, 1464)
    A.runtime(c["installed"])
    updated = C.rebind(A.installed_month, HERE=folder, MONTH_OWNER=month)(case, create=True)
    month_plan = C.read_pin(updated["month"]["node"])
    assert month_plan["task"]["id"] == C.MONTH and month_plan["task"]["outputs"] == [str(month / "runs" / C.MONTH)]
    assert month_plan["task"]["command"][-4:] == [str(folder / "month_adapter.py"), str(month), "compute", C.MONTH]
    assert month_plan["task"]["check_command"][-2:] == ["check", C.MONTH]
    assert C.rebind(A.installed_month, HERE=folder, MONTH_OWNER=month)(case) == updated
    callbacks = A.engine(sources)
    check = C.rebind(callbacks.month_preflight, CONTRACT=branches / "PAIR_CONTRACT.json")
    readback = check(updated, body_hash=False)
    assert readback["exact_payload_hashes"] == 0
    runner = N.daily_runner()
    assert (runner.TASK, runner.KEYS, runner.SAMPLES, runner.PREP) == (C.DAY, 69360, 72, C.FROZEN)
    fixed = C.read_pin(meta["plans"]["daily"])
    version = fixed["original_version_plan"]
    entry = runner.exact_entry(version)
    assert C.DAY in entry and repr(version) in entry
    sample = C.read_pin(sources["daily_sample"])
    assert sample["sample_count"] == 72 and Path(sample["source_scope"]["path"]).parent.name == C.DAY
    return {"contract_sha": digest, "pair": C.PAIR, "monthly_exact_original_node_readback_repeated": True,
            "day_original_bound_without_compute": True, "original_month_preflight_payload_hashes": 0, "original_case_bound_keys_and_samples": [69360,72,24705,1464]}


def ordering(h, root):
    floor = datetime(2026, 12, 8, 22, 10, tzinfo=timezone.utc)
    old, newest = (floor - timedelta(seconds=60)).isoformat(), floor.isoformat()
    identity = (42, "private-fixture")
    slot = {"controller_pid": 42, "controller_identity": list(identity)}
    earlier = {"closed_at": old, "posted_at": old, "last_predecessor_released_at": newest}
    good = slot | {"start_at": newest, "end_at": (floor + timedelta(minutes=5)).isoformat()}
    moment = floor + timedelta(seconds=1)
    assert A.verify_slot(good, slot, 42, identity, earlier, moment) > 0
    wrong = {"start_at": old, "end_at": good["end_at"]}
    h.refused(lambda: A.verify_slot(slot | wrong, slot, 42, identity, earlier, moment), "PAIR_EXPIRED_OR_PREMATURE_SLOT")
    h.refused(lambda: A.verify_slot(good, slot, 42, (42, "same-pid-new-start"), earlier, moment), "WRONG_LIVE_PAIR_PARENT")
    h.refused(lambda: G.timestamp("2026-12-08T22:10:00"), "WAVE27_RECEIPT_TIMEZONE_REQUIRED")
    prospective = root / "possibly-prior-cross"
    with patch.object(G, "CROSS_BOARD", prospective):
        assert G.intervening_cross({}, {}) is None
        prospective.mkdir()
        h.refused(lambda: G.intervening_cross({}, {}), "WAIT_ACTUAL_CROSS2017_016_024_PARENT", G.Pending)
        h.seal(prospective / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "native_exit": False})
        h.refused(lambda: G.intervening_cross({}, {}), "CROSS2017_ACTUAL_PARENT_WAIT_REQUIRED")
        h.seal(prospective / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "native_exit": 7})
        h.refused(lambda: G.intervening_cross({}, {}), "WAIT_CROSS2017_FAILED_ATTEMPT_RESOLUTION", G.Pending)
        h.seal(prospective / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "native_exit": 0})
        h.refused(lambda: G.intervening_cross({}, {}), "WAIT_ACTUAL_CROSS2017_016_024_SAME_INODE_RELEASE", G.Pending)
    return {"newest_cross_release_required_only_if_intervening": True, "no_cross_attempt_no_order_assertion": True,
            "old_release_window_same_pid_reuse_and_naive_clock_refused": True,
            "preliminary_nonzero_and_zero_without_actual_release_refused": True}


def main():
    approved, engine = P.validate_preview()
    with TemporaryDirectory(prefix="private-day02-month33-", dir=HERE) as temp:
        root = Path(temp)
        h = helper()
        with patch.object(h, "META", root / "PRIVATE_HELPER_META.json"):
            h.seal(h.META, {"original_interface": {"engine_release": engine}})
            h.sandbox(root)
            results = {"contract": scope_contract(root / "contract", approved, engine, h),
                       "predecessor_ordering": ordering(h, root),
                       "pair_both": h.joined(root / "both"),
                       "pair_daily_failure": h.joined(root / "day-fail", "daily"),
                       "pair_month_failure": h.joined(root / "month-fail", "month"),
                       "actual_outer_parent": h.parent_and_release(root / "outer-pass", 0),
                       "actual_outer_parent_failure": h.parent_and_release(root / "outer-fail", 13)}
    return {"status": "PASS_DAY02_MONTH33_MANAGED_PRIVATE_PROCESSES", "pair": C.PAIR,
            "source_approved_handoff": C.pin(P.PREVIEW), **results,
            "production_started": False, "formal_written": False, "production_lock_opened": False}


if __name__ == "__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    print(json.dumps(main(), ensure_ascii=False, indent=2))
