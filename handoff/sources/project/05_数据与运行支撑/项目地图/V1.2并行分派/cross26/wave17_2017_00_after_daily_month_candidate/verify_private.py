"""Rehearse the future receipt contract in private paths with no external process or shared lock."""

import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import preflight as P


def test(root):
    pair_home = root / "pair"
    run = pair_home / "managed_pair_candidate/controller_runs/day01-month31-after-fiscal128"
    adoption = pair_home / "adoption_candidate"
    follow = pair_home / "follow/FINAL_READBACK.json"
    fiscal = root / "fiscal/FINAL_READBACK.json"
    lock = {"path": str(root / "privately-modelled-inode"), "device": 777, "inode": 998}
    state = {k: {"accepted_bucket_years": counts[0], "accepted_keys": counts[1]} for k, counts in P.PAIR_COUNTS.items()}
    events = [{"task_id": key} for key in P.PAIR]
    at = lambda minute: f"2026-01-02T02:{minute:02}:00+00:00"

    def store(path, doc):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(doc))
        return P.pin(path)

    def wait(path, launch, phase_minute):
        streams = [store(path.with_suffix("." + stream), {}) for stream in ("stdout", "stderr")]
        return store(path, {"source": "ACTUAL_PARENT_WAIT", "pid": 11, "native_exit": 0, "launch": launch,
                            "stdout": streams[0], "stderr": streams[1], "at": at(phase_minute)})

    def make(*, bad_b=False, alien_lock=False, old_fiscal=False, repeated=False):
        fr = store(fiscal, {"status": "WAVE26_FISCAL128_READBACK" if not old_fiscal else "WAVE25_FISCAL126_READBACK",
                           "scope": "fiscal162.202006.202007", "at": at(1)})
        launch = store(run / "LAUNCH.json", {"pid": 11, "argv": ["python", "-I", "-B", "-u",
            str(pair_home / "managed_pair_candidate/controller.py"), "parent", "--job", run.name]})
        nw = wait(run / "WAIT.json", launch, 30)
        nr = store(run / "RESULT.json", {"fixture": True})
        rr = store(run / "SAME_INODE_RELEASE.json", lock | {
            "inode": lock["inode"] + int(alien_lock), "parent_actual_wait": nw, "pair_result": nr,
            "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True, "closed": True, "closed_at": at(31)})
        phases = {}
        for role, keys, samples in (("daily", 69306, 72), ("month", 27267, 1464)):
            owner = root / role
            receipt = store(owner / "report.json", {"complete": True, "observed": {"counts": {
                "structure": {"mode": "full", "expected": keys, "checked": keys, "differences": 0},
                "numeric": {"mode": "prespecified_sample", "expected": samples, "checked": samples, "differences": 0}}}})
            exits = {}
            for phase in ("compute", "check"):
                exits[phase] = store(owner / (phase + ".exit.json"), {"phase": phase, "supervisor_exit": 0,
                    "native_exit": 2 if bad_b and role == "month" and phase == "check" else 0, "reason": None})
            phases[role] = {"receipt": receipt, "exits": exits}
        term = store(run / "NATIVE_TERMINAL_READBACK.json", {"status": "ACTUAL_PAIR_DAY01_MONTH31_RELEASED", "pair": P.PAIR,
            "actual_parent_wait": nw, "original_result": nr, "same_inode_release": rr, "original_A_B_phases": phases})
        pl = store(adoption / "post-001/POST_LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "pid": 11})
        pw = wait(adoption / "post-001/POST_WAIT.json", pl, 34)
        formal = store(adoption / "FORMAL_POST.json", {"events": events, "parent_actual_wait": nw, "same_inode_release": rr})
        ar = store(adoption / "FINAL_READBACK.json", {"status": "NATIVE_PAIR_FORMAL_READBACK_PASSED", "scope": P.PAIR,
            "formal_post": formal, "post_wait": pw, "formal_events": events, "native_wait": nw, "native_result": nr,
            "native_readback": term, "same_inode_release": rr, "fiscal_final": fr, "counts": P.PAIR_COUNTS,
            "repeat_added": int(repeated), "key_total_this_pair": 96573, "sample_total_this_pair": 1536, "at": at(34)})
        store(follow, {"status": "PASSED_ORIGINAL_DAY01_MONTH31_NATIVE_AND_JOINT_FORMAL", "scope": P.PAIR,
                       "original_formal": ar, "original_native_wait": nw, "original_result": nr,
                       "same_inode_release": rr, "counts": P.PAIR_COUNTS})

    with patch.multiple(P, PAIR_HOME=pair_home, PAIR_RUN=run, PAIR_ADOPT=adoption, PAIR_FOLLOW=follow, FISCAL_FINAL=fiscal):
        assert P.daily_month_guard(state, events, lock)["status"].startswith("WAIT_ACTUAL_DAILY01")
        for alteration, reason in [("bad_b", "DAILY_MONTH_NONZERO_OR_UNVERIFIED_ORIGINAL_PHASE:month"),
                                   ("alien_lock", "DAILY_MONTH_ACTUAL_ORIGINAL_POST_AND_RELEASE_REQUIRED"),
                                   ("old_fiscal", "DAILY_MONTH_ACTUAL_ORIGINAL_POST_AND_RELEASE_REQUIRED"),
                                   ("repeated", "DAILY_MONTH_ACTUAL_ORIGINAL_POST_AND_RELEASE_REQUIRED")]:
            make(**{alteration: True})
            try:
                P.daily_month_guard(state, events, lock)
            except ValueError as error:
                assert str(error) == reason
            else:
                raise AssertionError("Rejected condition did not fail: " + alteration)
        make()
        for exitcode, stdout, expected in [(0, "p431\n", "WAIT_OTHER_PRODUCTION_INODE_OPENERS"),
                                            (1, "", "ORIGINAL_DAILY_MONTH_FORMAL_RELEASE_VERIFIED")]:
            with patch.object(P.subprocess, "run", return_value=SimpleNamespace(returncode=exitcode, stdout=stdout, stderr="")):
                assert P.daily_month_guard(state, events, lock)["status"] == expected
    return {"status": "PRIVATE_RECEIPT_CONTRACT_PASS", "pending_missing": True, "accepted_exact_fixture": True,
            "waited_other_openers": True, "rejected_nonzero_B_foreign_inode_old_fiscal_repeated_post": True,
            "actual_production_started": False, "production_lock_opened": False, "formal_write": False}


if __name__ == "__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    with TemporaryDirectory(dir=HERE, prefix="private-pair-custody-") as directory:
        print(json.dumps(test(Path(directory)), indent=2))
