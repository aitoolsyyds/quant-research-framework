"""Seal only the released read-only Wave33 day/month previews and their custody gaps."""
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys

import preview as p


HERE, LANES = p.HERE, p.LANES
LOCK = LANES / "v12-heavy.lock"
WAVE23 = LANES / "fiscal/wave23_candidate"
WAVE24 = LANES / "fiscal/wave24_readonly_candidate"
CROSS16 = LANES / "cross26/wave16_frozen_176_184_candidate"
FORMAL = WAVE23 / "adoption_candidate/FINAL_READBACK.json"
RECEIPT = HERE / "HANDOFF.json"
DAY_AXIS, MONTH_AXIS = "OTHER39_daily6_formal_axis_current", "MONTH61_formal_axis_current"


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    assert path.is_absolute() and path.resolve() == path
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def exact(ref):
    path = Path(ref["path"])
    assert pin(path) == ref
    return read(path)


def inode(path):
    stat = path.lstat()
    return {"path": str(path), "device": stat.st_dev, "inode": stat.st_ino}


def read_if(path):
    return pin(path) if path.is_file() else None


def scan_runtime():
    cross = []
    for owner in ("attempt-001", "attempt-002"):
        base = CROSS16 / owner / "continuation_wait"
        cross.append({"attempt": owner, "actual_wait": read_if(base / "WAIT.json"),
                      "release": read_if(base / "SAME_INODE_RELEASE.json")})
    holders = subprocess.run(["lsof", "-nP", "-Fp", str(LOCK)], capture_output=True, check=False, text=True, timeout=10)
    assert holders.returncode in (0, 1) and not holders.stderr
    return dict(known_fiscal122_formal=read_if(FORMAL), Cross16=cross,
                known_wave24_signature_preflight=read_if(WAVE24 / "SIGNATURE_PREFLIGHT_OBSERVED.json"),
                shared_inode=inode(LOCK), observed_open_pids=[int(line[1:]) for line in holders.stdout.splitlines()
                                                             if line.startswith("p")])


def build():
    scan_path = HERE / "QUEUE_SCAN.json"
    scan_ref = pin(scan_path)
    scan = exact(scan_ref)
    day_ref, month_ref = (pin(HERE / name) for name in ("DAILY_PREFLIGHT.json", "MONTH_PREFLIGHT.json"))
    day, month = map(exact, (day_ref, month_ref))
    d, m = scan["daily"], scan["monthly"]
    assert (d["first_unposted"], m["unowned_in_frozen_order"][0]) == (day["scope"], month["scope"]) == p.PAIR
    assert d["original_first_ordinal"] == 197 and not m["retained"]["read_only_adoption_candidates"]
    assert scan_ref == day["queue"] == month["queue"] and all(proof["three_books_unchanged"] for proof in (day, month))
    assert all(proof["production_started"] is proof["production_lock_opened"] is False for proof in (day, month))
    assert d["pending"][0]["state"] == "NO_FOUND_OWNER_CONTROL_OR_WORKER"
    assert next(row for row in m["pending"] if row["scope"] == month["scope"])["status"] == "FROZEN_RELEASED_UNOWNED"
    control = exact(month["control"])
    monthly = control["month"]
    annual = exact(monthly["year_readset"])
    monthly_reads = annual["prepared_payloads"] + annual["public_references"] + annual["B_payloads"]
    daily_cache = {row["path"] for row in day["frozen"]["cache"]}
    daily_refs = {row["path"]: row for row in day["frozen"]["input_refs"]}
    monthly_refs = {row["path"]: row for row in monthly_reads}
    shared_inputs = daily_refs.keys() & monthly_refs.keys()
    overlap = daily_cache & monthly_refs.keys()
    assert len(shared_inputs) == 1
    common, = shared_inputs
    assert Path(common).name == "XNAS_alias_schedule_1971_2026.csv.gz" and daily_refs[common] == monthly_refs[common]
    actual = scan_runtime()
    prior = exact(pin(p.FORMAL))
    release = exact(prior["same_inode_release"])
    private = inode(Path(monthly["private_lock"]))
    assert actual["shared_inode"] == {key: release[key] for key in ("path", "device", "inode")}
    assert actual["shared_inode"]["inode"] != private["inode"] and not overlap
    evidence = {key: pin(Path(ref["path"])) for key, ref in scan["formal_three_books"].items()}
    assert evidence == scan["formal_three_books"], "REAL_FORMAL_BOOKS_MOVED_SINCE_PREVIEW"
    assert day["input_permission_passed"] and day["original_plan"]["installed_exit"]["exit"] == 0
    assert not month["raw_quotes_opened"] and not month["payload_rows_decoded"]
    assert (day["frozen"]["keys"], day["frozen"]["samples"], monthly["keys"], monthly["samples"]) == (59502, 72, 24400, 1464)
    projected = {axis: {"accepted_bucket_years": branch["axis"]["accepted_bucket_years"] + 1,
                        "accepted_keys": branch["axis"]["accepted_keys"] + keys}
                 for axis, branch, keys in ((DAY_AXIS, d, 59502), (MONTH_AXIS, m, 24400))}
    return {
        "status": "WAVE33_EXACT_READ_ONLY_PREVIEWS_PASSED_WITH_PRODUCTION_CUSTODY_PENDING",
        "at": datetime.now(timezone.utc).isoformat(), "pair": list(p.PAIR), "queue": scan_ref,
        "formal_three_books_before_new_fiscal_appends": scan["formal_three_books"],
        "prior_wave32": {"formal": pin(p.FORMAL), "final_readback": pin(p.FINAL), "post_wait": pin(p.FINAL.with_name("POST_WAIT.json")),
                        "pair_result": prior["pair"], "parent_wait": prior["parent_actual_wait"],
                        "same_inode_release": prior["same_inode_release"], "events": prior["events"]},
        "daily": {"preflight": day_ref, "scope": p.PAIR[0], "ordinal": 197, "keys": 59502, "fixed_samples": 72,
                  "frozen_frames": day["frozen"]["frame_count"], "permitted_input_refs": len(daily_refs),
                  "approved_cache_parts": len(daily_cache), "installed_original_plan_exit": 0,
                  "legacy_registry_refusal": day["original_plan"]["original"]["dry_runs"]["legacy_registry"],
                  "original_queue": d["original_queue"], "other_retained_unposted": [r["scope"] for r in d["pending"]
                                                                                    if r["state"] == "OWNER_OR_RETAINED_OUTPUT"]},
        "monthly": {"preflight": month_ref, "scope": p.PAIR[1], "keys": 24400, "fixed_samples": 1464,
                    "prepared_payloads": len(annual["prepared_payloads"]), "public_references": len(annual["public_references"]),
                    "B_payloads": len(annual["B_payloads"]), "private_lock": private, "original_control": month["control"],
                    "raw_quote_opens": False, "payload_rows_decoded": False, "original_negative_cases": month["native_refusals"],
                    "old_incomplete_owners": m["retained"]["status_counts"],
                    "old_complete_adoption_candidates": len(m["retained"]["read_only_adoption_candidates"])},
        "prepared_cache_overlap_count": len(overlap), "shared_read_only_calendar": daily_refs[common], "projected_after_joint_formal_only": projected,
        "observed_current_prerequisites": actual,
        "handoff_contract_pending": [
            "Collect original Wave23 fiscal122 native parent, A/B, same inode release and actual successful formal writer with three-book readback.",
            "Collect actual Cross16 176_184 parent, A/B, independent review and same inode release after Fiscal122.",
            "The coordinator selected Wave23, Cross16, Wave24, then the day/month pair. Collect the actual fiscal124 native/formal custody before the pair.",
            "Refresh both original pending queues and only accept the permitted current fiscal events advancing this baseline. Confirm two fresh owners, acceptable limits, and no production inode opener.",
            "Use a new composite controller binding the two scopes and their new owner paths, with one actual shared descriptor and the separate monthly private lease. Only the original coordinator can open a bounded window.",
            "Collect actual two branch parent waits, each native A/B, parent wait and independently reacquired same inode, then physically recheck both and post with the original recoverable three-book route.",
        ],
        "existing_exact_pair_managed_entry_found": False, "authorization_issued": False, "production_started": False,
        "shared_lock_opened": False, "common_ledgers_written": False,
    }


if __name__ == "__main__":
    assert __debug__ and sys.argv[1:] in ([], ["--seal"])
    report = build()
    if sys.argv[1:]:
        with RECEIPT.open("x", encoding="utf-8") as stream:
            json.dump(report, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        ref = pin(RECEIPT)
        assert exact(ref) == report
        report = ref
    print(json.dumps(report, ensure_ascii=False))
