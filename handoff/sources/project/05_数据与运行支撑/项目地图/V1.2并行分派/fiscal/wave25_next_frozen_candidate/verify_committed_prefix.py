"""Independently verify Wave25 bucket outputs that the real original compute has committed."""

from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

from pyarrow.parquet import ParquetFile

import managed as native


HERE = Path(__file__).resolve().parent
OLDER = HERE.parent / "wave24_readonly_candidate"
sys.path.insert(0, str(OLDER))
from independent_structural_readback import COLUMNS, FILES, check_pin, pin, read, require
sys.path.pop(0)
RUN = native.HOME / "run-001"


def verified_bucket(period, bucket, marker, frozen):
    signature = pin(marker)
    commit = read(marker)
    expected = frozen["keys_by_bucket"][f"{bucket:02d}"]
    cutoff = datetime.fromisoformat(frozen["decision_at"])
    require(commit["status"] == "COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED"
            and commit["origin"] == "REAL" and commit["period"] == period and commit["bucket"] == bucket
            and commit["keys"] == expected and datetime.fromisoformat(commit["decision_at"]) == cutoff
            and set(commit["files"]) == FILES, f"FROZEN_FISCAL_BUCKET_MISMATCH:{period}:{bucket}")
    for name, reference in commit["files"].items():
        check_pin(marker.parent / f"{name}.parquet", reference)
    facts = ParquetFile(marker.parent / "facts.parquet").read(columns=COLUMNS).to_pydict()
    keys = set()
    securities, states, clocks = Counter(), Counter(), Counter()
    for security, source, component, month, state, signal, latest, published, available in zip(
            *(facts[name] for name in COLUMNS), strict=True):
        key = (security, source, component)
        require(all(key) and key not in keys and month == period and security.startswith("SHARADAR:")
                and int(security.split(":")[1]) % 64 == bucket, f"FISCAL_KEY_OR_BUCKET_DRIFT:{period}:{bucket}:{key}")
        keys.add(key)
        securities[security] += 1
        states[state] += 1
        for field, value in zip(COLUMNS[5:], (signal, latest, published, available), strict=True):
            if value is None:
                continue
            at = datetime.fromisoformat(value)
            require(at.utcoffset() is not None, f"FISCAL_UNZONED_CLOCK:{key}:{field}")
            if field in COLUMNS[5:7]:
                require(at <= cutoff, f"FISCAL_FROZEN_MODEL_CUTOFF_MISMATCH:{key}:{field}")
            clocks[field] += 1
    check_pin(marker, signature)
    require(len(keys) == commit["keys"] and states == commit["states"] and set(securities.values()) == {162},
            f"FISCAL_COMMITTED_BUCKET_ROWS_MISMATCH:{period}:{bucket}")
    return {"bucket": bucket, "commit": signature, "keys": len(keys), "securities": len(securities),
            "states": dict(states), "present_clocks": dict(clocks)}


def observe():
    stage_ref = pin(native.STAGING)
    stage = read(native.STAGING)
    frozen_path = HERE / "FROZEN_PREFLIGHT.json"
    frozen_ref = pin(frozen_path)
    frozen = read(frozen_path)
    launch_path = RUN / "compute.launch.json"
    launch_ref = pin(launch_path)
    launch = read(launch_path)
    identity = read(RUN / "compute.identity.json")
    require(stage["scope"] == frozen["scope"] == "fiscal162.202004.202005"
            and stage["expected_keys"] == frozen["scope_keys"] == 778896
            and stage["expected_samples"] == frozen["fixed_samples"] == 5832
            and list(stage["periods"]) == list(frozen["per_month"]) == ["202004", "202005"]
            and launch["argv"][3:6] == [str(HERE / "managed.py"), "child", "compute"]
            and launch["argv"][-1] == identity["staged_sha256"] == stage_ref["sha256"]
            and launch["observed_process_identity"] == [identity["pid"], identity["start_identity"]],
            "FISCAL_WAVE25_FROZEN_STAGE_OR_ORIGINAL_LAUNCH_DRIFT")
    sections = {}
    for period, spec in frozen["per_month"].items():
        candidates = [RUN / "output" / f"period={period}" / f"bucket={bucket:02d}" / "commit.json" for bucket in range(64)]
        observed = [verified_bucket(period, bucket, marker, spec)
                    for bucket, marker in enumerate(candidates) if marker.is_file()]
        sections[period] = {"committed_buckets": len(observed), "expected_buckets": 64,
                            "verified_keys": sum(row["keys"] for row in observed), "source": observed}
    wait_path = RUN / "compute.exit.json"
    terminal = None
    if wait_path.is_file():
        wait = read(wait_path)
        require(wait["source"] == "OWN_SUBPROCESS_WAIT" and wait["pid"] == launch["pid"]
                and wait["launched"] == launch_ref and type(wait["exit_code"]) is int,
                "FISCAL_WAVE25_ORIGINAL_COMPUTE_EXIT_BINDING_DRIFT")
        terminal = {"result": pin(wait_path), "actual_exit": wait["exit_code"]}
    check_pin(native.STAGING, stage_ref)
    check_pin(frozen_path, frozen_ref)
    return {"status": "FISCAL_WAVE25_ORIGINAL_COMMITTED_BUCKETS_INDEPENDENT_STRUCTURE_READBACK",
            "at": datetime.now(timezone.utc).isoformat(), "launch": launch_ref, "terminal": terminal,
            "frozen": frozen_ref, "staging": stage_ref, "months": sections,
            "independent_numeric_samples_counted_here": 0, "formal_credit": 0}


if __name__ == "__main__":
    print(json.dumps(observe(), ensure_ascii=False, indent=2))
