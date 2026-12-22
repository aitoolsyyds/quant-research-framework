"""Run the frozen September comparator once A has committed all 64 buckets."""

from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import sys
from zoneinfo import ZoneInfo

import pyarrow as pa


HERE = Path(__file__).resolve().parent
ATTEMPT = HERE.parent / "attempt-001"
OUTPUT = ATTEMPT / "run-001" / "output"
SCOPE = "fiscal162.202109.202110"
PERIOD = "202109"
KEYS = 499_932
SAMPLES = 2_916


def read_bound(reference):
    path = Path(reference["path"])
    payload = path.read_bytes()
    assert len(payload) == reference["bytes"]
    assert sha256(payload).hexdigest() == reference["sha256"]
    return payload


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and os.nice(0) >= 15
    launch = json.loads((ATTEMPT / "controller_launch/LAUNCH.json").read_bytes())
    stage_ref = launch["staged"]
    assert Path(stage_ref["path"]) == ATTEMPT / "STAGING.json"
    stage = json.loads(read_bound(stage_ref))
    assert stage["scope"] == SCOPE and stage["periods"] == [PERIOD, "202110"]
    month_path = OUTPUT / f"commit_{PERIOD}.json"
    if not month_path.is_file():
        print(json.dumps({"scope": SCOPE, "period": PERIOD, "status": "WAIT_MONTH_COMMIT"}))
        return 75

    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    comparator = stage["independent_adapter"]
    wrapper = stage["wrapper"]
    read_bound(comparator)
    read_bound(wrapper)
    sys.path.insert(0, str(Path(comparator["path"]).parent))
    import check_fiscal as checker

    sys.path.insert(0, str(Path(wrapper["path"]).parent))
    import versioned

    assert Path(checker.__file__).resolve() == Path(comparator["path"])
    assert Path(versioned.__file__).resolve() == Path(wrapper["path"])
    month_pin, month = checker.doc(month_path)
    assert month["keys"] == KEYS and month["new_buckets"] == 64 and month["retained_buckets"] == 0
    commits = {row["bucket"]: row["commit"] for row in month["buckets"]}
    assert len(month["buckets"]) == len(commits) == 64 and set(commits) == set(range(64))
    policy = stage["policy"]
    _, config = checker.config(Path(policy["path"]), policy["sha256"])
    *_, frozen = versioned.install()(config, stage["periods"], execution=True)
    plan = frozen["calculation_plan"]["months"][PERIOD]
    expected = frozen["independent_ready"][PERIOD]
    assert expected == stage["expected"][PERIOD]["ready"]
    assert plan["total_keys"] == KEYS and plan["decision_at"] == stage["calendar"][PERIOD]["decision_at"]
    result = checker.compare_month(checker.comparator(config), PERIOD, OUTPUT / f"period={PERIOD}", plan, expected, commits)
    assert checker.doc(month_path)[0] == month_pin
    assert result["keys"] == KEYS and result["independent_cases"] == SAMPLES and result["difference_count"] == 0
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    assert rss < 2 << 30

    at = datetime.now(ZoneInfo("Australia/Melbourne"))
    report = {
        "status": "PASS_WAVE33_INDEPENDENT_SEPTEMBER_MONTH_READBACK",
        "at": at.isoformat(),
        "scope": SCOPE,
        "month_commit": month_pin,
        "result": result,
        "peak_rss_bytes": rss,
        "formal_pair_b_or_post": False,
        "formal_books_written": False,
    }
    receipt = HERE / f"SEPTEMBER_INDEPENDENT_{at:%H%M%S_%f}.json"
    with receipt.open("x", encoding="utf-8") as stream:
        json.dump(report, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    assert json.loads(receipt.read_bytes()) == report
    print(json.dumps({"receipt": str(receipt), "result": result}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
