"""Read back closed private measurements, original custody and the measured storage budget."""
import json
from pathlib import Path
import sys

from freeze import BOUNDED_BUNDLES, HERE, need, pin, sha


def read(path):
    return json.loads(path.read_bytes())


def check(run, label, scopes):
    start, end = read(run / "LAUNCH.json"), read(run / "WAIT.json")
    need(start["pid"] == end["pid"] and start["parent"] == end["parent"]
         and end["source"] == "OWN_SUBPROCESS_WAIT" and end["exit_code"] == 0 and end["reason"] is None
         and start["argv"][-2:] == [str(run), label]
         and end["max_observed_total_child_group_rss_bytes"] <= start["rss_cap_bytes"], "PRIVATE_ACTUAL_CLOSED_PASS_REQUIRED")
    report = read(run / "CHILD_STDOUT.json")
    member_shas = {name: ref["sha256"] for scope in scopes for name, ref in scope["members"].items()}
    expected_tree = sha(json.dumps(member_shas, sort_keys=True).encode())
    need(report["source_members"] == len(member_shas) and report["keys"] == sum(x["keys"] for x in scopes)
         and report["status"] == "PASS_ALL_MEMBERS_RESTORED_AND_SHA_VERIFIED_FROM_DISK", "WRONG_RESTORE_COVERAGE")
    observed = {}
    for mode, measured in report["results"].items():
        archive = run / f"{mode}.zst"
        st = archive.stat()
        need(measured["archive"] == pin(archive) and (st.st_dev, st.st_ino) == (measured["device"], measured["inode"])
             and measured["restored"] == {"files": len(member_shas), "members_sha256_tree": expected_tree},
             "CLOSED_ARCHIVES_OR_RESTORE_CUSTODY_CHANGED")
        alloc = st.st_blocks * 512
        observed[mode] = {"logical_bytes": st.st_size, "closed_allocated_bytes": measured["allocated_bytes"],
                          "readback_allocated_bytes": alloc, "allocation_same_after_wait": alloc == measured["allocated_bytes"],
                          "readback_bytes_per_key": alloc / report["keys"], "members_restored_sha256": len(member_shas),
                          "pack_elapsed_observed_seconds": measured["pack_elapsed_observed_seconds"],
                          "archive_ref": measured["archive"]}
    return {"label": label, "keys": report["keys"], "archives": observed, "actual_wait": pin(run / "WAIT.json"),
            "child_result": pin(run / "CHILD_STDOUT.json"), "source_allocated": report["source_attributed_allocated_bytes"],
            "source_logical": report["source_logical_bytes"], "observed_child_group_peak": end["max_observed_total_child_group_rss_bytes"]}


def total(rows, budget):
    keys = sum(r["keys"] for r in rows)
    whole = sum(r["archives"]["whole_file"]["readback_allocated_bytes"] for r in rows)
    frame = sum(r["archives"]["frame"]["readback_allocated_bytes"] for r in rows)
    return {"keys": keys, "whole": whole, "frame": frame, "whole_allocated_bytes_per_key": whole / keys,
            "frame_allocated_bytes_per_key": frame / keys,
            "portfolio_difference_bytes_per_key_to_old_budget": frame / keys - budget}


if __name__ == "__main__":
    home = Path(sys.argv[1]).resolve(strict=True)
    need(home.parent == HERE and home.name.startswith("expanded-run-"), "OWNED_PRIVATE_BATCH_REQUIRED")
    frozen = read(HERE / "SELECTION.json")
    scopes = frozen["scopes"]
    now = read(home / "BATCH_RESULT.json")
    budget = frozen["previous_budget_bytes_per_key"]
    singles = []
    bundles = []
    joined = None
    for label in now["completed"]:
        if label == "joined":
            joined = check(home / label, label, scopes)
        elif label in BOUNDED_BUNDLES:
            matched = [scope for scope in scopes if scope["label"] in BOUNDED_BUNDLES[label]]
            bundles.append(check(home / label, label, matched))
        else:
            approved, = (scope for scope in scopes if scope["label"] == label)
            sample = check(home / label, label, [approved])
            singles.append(sample | {k: approved[k] for k in ("year", "native", "days", "states", "density_selection")})
    years = {year: total([r for r in singles if r["year"] == year], budget) for year in sorted({r["year"] for r in singles})}
    print(json.dumps({
        "status": "PRIVATE_COMPLETE" if now["survived"] else "PRIVATE_PARTIAL_WITH_ACTUAL_FAILURE_RETAINED",
        "closed_batch": pin(home / "BATCH_RESULT.json"), "budget_bytes_per_remaining_key_0529": budget,
        "security_years": singles, "per_calendar_year": years, "six_individually_packed_weighted": total(singles, budget) if singles else None,
        "joined": joined, "joined_total": total([joined], budget) if joined else None,
        **({"bounded_bundles": bundles, "bounded_bundles_weighted": total(bundles, budget)} if bundles else {}),
        "historical_gap": frozen["missing_year_interval"],
        "physical_extent_sharing_or_filesystem_compression_at_scale_tested": False,
        "projection_of_unsupported_years_or_whole_history_fit": False,
        "source_originals_replaced": False, "production_applied": False,
    }, ensure_ascii=False, indent=2))
