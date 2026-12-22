"""Compare all three weeks of the sealed source in the official and patched reader."""
import json
import subprocess
import sys

from verify_wave17 import DATA, ENV, HERE, OLD_MANIFEST, PORTAL, write


READER = """from datetime import date
from domains.historical_performance.close_reports import view
from pathlib import Path
import json,sys
manifest=Path(sys.argv[1])
out=[]
for key,week in json.loads(manifest.read_text())['weeks'].items():
    for strategy in ('mom12m','assetgrowth','combined'):
        for when in ('2026-12-07T15:00:00Z','2026-12-07T17:00:00Z'):
            out.append([view(manifest,strategy,'week',date.fromisoformat(key),when),
                        view(manifest,strategy,'day',date.fromisoformat(week['sessions'][-1]),when)])
print(json.dumps(out))
"""


def run(path):
    args = [sys.executable, "-B", "-c", READER, str(OLD_MANIFEST)]
    result = subprocess.run(args, env={**ENV, "PYTHONPATH": str(path)}, check=True,
                            capture_output=True, text=True)
    return json.loads(result.stdout), result.returncode


def without_weekly_snapshot(value):
    row = json.loads(json.dumps(value))
    row.pop("ledger_snapshot_id", None)
    for node in row["timeline"]:
        node["summary"].pop("ledger_snapshot_id", None)
    return row


def main():
    official, original_exit = run(PORTAL)
    candidate, candidate_exit = run(HERE / "portal_mirror" / DATA / "Investment_OS_2.0")
    result = []
    for (old, old_day), (new, new_day) in zip(official, candidate, strict=True):
        assert old_day == new_day
        if new["status"] == "ready":
            assert new_day["status"] == "ready" and new["ledger_snapshot_id"] == new_day["ledger_snapshot_id"]
            assert all(new[key] == new_day[key] for key in ("ledger_event_upper_seq", "valuation_as_of"))
        else:
            assert new == old
        assert without_weekly_snapshot(old) == without_weekly_snapshot(new)
        result.append({"strategy": new["strategy"], "week": new["date"], "reported_at": new["reported_at"],
                       "status": new["status"], "canonical_snapshot": old.get("ledger_snapshot_id"),
                       "candidate_snapshot": new.get("ledger_snapshot_id"), "bound_final_session": new_day["date"],
                       "unchanged_original_report": True})
    assert len(result) == 18 and sum(x["status"] == "ready" for x in result) == 9
    write(HERE / "weekly_projection_matrix.json", {
        "status": "PASS", "official_04_exit_code": original_exit, "candidate_04_exit_code": candidate_exit,
        "checks": len(result), "cases": result,
    })
    print("PASS: 18 comparisons and 9 exact last-session references")


if __name__ == "__main__":
    main()
