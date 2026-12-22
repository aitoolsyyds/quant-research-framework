"""Read the completed January month with the frozen comparator while the pair continues."""
from datetime import datetime
import json
import os
from pathlib import Path
import resource
import sys

import pyarrow as pa


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and os.nice(0) >= 15
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    here = Path(__file__).resolve().parent
    stage_path = here.parent / "managed_candidate/attempt-001/STAGING.json"
    stage = json.loads(stage_path.read_bytes())
    output = stage_path.parent / "run-001/output"
    compare = Path(stage["independent_adapter"]["path"])
    sys.path.insert(0, str(compare.parent))
    import check_fiscal as checker

    assert checker.metadata(compare, stage["independent_adapter"])[0] == stage["independent_adapter"]
    period = "202101"
    assert stage["scope"] == "fiscal162.202101.202102" and stage["periods"] == [period, "202102"]
    month_ref = output / f"commit_{period}.json"
    month_pin, month = checker.doc(month_ref)
    assert month["keys"] == 426060 and month["new_buckets"] == 64 and month["retained_buckets"] == 0
    commits = {row["bucket"]: row["commit"] for row in month["buckets"]}
    assert set(commits) == set(range(64)) and len(month["buckets"]) == 64
    policy = stage["policy"]
    _, cfg = checker.config(Path(policy["path"]), policy["sha256"])
    wrapper = Path(stage["wrapper"]["path"])
    assert checker.metadata(wrapper, stage["wrapper"])[0] == stage["wrapper"]
    sys.path.insert(0, str(wrapper.parent))
    import versioned

    *_, frozen = versioned.install()(cfg, stage["periods"], execution=True)
    plan = frozen["calculation_plan"]["months"][period]
    expected = frozen["independent_ready"][period]
    assert expected == stage["expected"][period]["ready"]
    assert plan["total_keys"] == month["keys"] and plan["decision_at"] == stage["calendar"][period]["decision_at"]
    kernel = checker.comparator(cfg)
    result = checker.compare_month(kernel, period, output / f"period={period}", plan, expected, commits)
    assert checker.doc(month_ref)[0] == month_pin
    assert result["keys"] == 426060 and result["independent_cases"] == 2916 and result["difference_count"] == 0
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    assert rss < 2 << 30
    at = datetime.now().astimezone()
    report = {
        "status": "ORIGINAL_INDEPENDENT_JANUARY_MONTH_READBACK_PASSED", "at": at.isoformat(),
        "month_commit": month_pin, "scope": stage["scope"], "result": result, "peak_rss_bytes": rss,
        "formal_pair_B_or_post": False, "formal_books_written": False,
    }
    dest = here / ("JANUARY_INDEPENDENT_" + at.strftime("%H%M%S_%f") + ".json")
    with dest.open("x") as stream:
        json.dump(report, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    assert json.loads(dest.read_bytes()) == report
    print(dest)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
