"""Reuse the original C100 independent checks on a checkpoint recovery."""

import argparse
from hashlib import sha256
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
FACTOR = ROOT / "因子研究与量化选股"
CONTROL = FACTOR / "中控/新中控接手_2026-12-01"
PHASE = FACTOR / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
PRODUCER = PHASE / "C_递归77双路读取入口修复_v100"
PLAN = PHASE / "C_技术77递归完整池准备_v96/scope_and_readplan.json"
ORIGINAL = CONTROL / "verify_C100_fixed_prefix_bucket_v1.py"
ORIGINAL_DIGEST = "6968dcb50622abb785dc1148faa3abff775317e6636dee9478041e4c75d527ca"
RECOVERY_GATE = HERE / "ORIGINAL_RESUME_GATE.json"
RECOVERED_BUCKETS = (5, 6)


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(path):
    body = path.read_bytes()
    return {"bytes": len(body), "sha256": sha256(body).hexdigest()}


def read(path):
    return json.loads(path.read_bytes())


def verify(bucket, reference=False):
    require(bucket == 19 if reference else bucket in RECOVERED_BUCKETS, "BUCKET_OUTSIDE_THIS_REVIEW")
    home = PRODUCER / "buckets" / f"bucket_{bucket:02d}"
    receipt = home / "bucket_commit.json"
    require(receipt.is_file(), "ORIGINAL_PRODUCER_COMMIT_REQUIRED")
    plan = read(PLAN)
    expected = next(row for row in plan["buckets"] if row["bucket"] == bucket)
    natives = {row["native"] for row in expected["targets"]}
    output = home / ("run1" if reference else "checkpoint_recovery")
    window = home / "run1" / "window.parquet"
    commit = read(receipt)
    gate = read(RECOVERY_GATE)
    authority = gate["authority"]
    require(digest(Path(authority["path"])) == {k: authority[k] for k in ("sha256", "bytes")},
            "ORIGINAL_RELEASE_DRIFT")
    require(commit["bucket"] == bucket and commit["authority"] == authority["sha256"] and
            commit["status"] == "COMPLETE_MATCH" and commit["keys"] == expected["expected_keys"] and
            Path(commit["output_dir"]) == output and output.resolve() == output,
            "ORIGINAL_COMMIT_SCOPE_OR_OWNER_MISMATCH")
    require(all(Path(member).name == member and (output / member).resolve() == output / member
                for member in commit["members"]), "OUTPUT_MEMBER_OUTSIDE_ORIGINAL_OWNER")
    require(digest(output / "result.json") == commit["result"] == commit["members"]["result.json"],
            "ORIGINAL_RESULT_DIGEST_MISMATCH")
    result = read(output / "result.json")
    require({row["native"] for row in result["outputs"]} == natives and len(result["outputs"]) == len(natives) and
            all(Path(row["path"]) == output / f'{row["native"]}.jsonl.gz' and
                Path(row["path"]).name in commit["members"] for row in result["outputs"]),
            "ORIGINAL_RESULT_MEMBER_SET_MISMATCH")

    bound_window = digest(window)
    require(window.resolve() == window and result["window"] == bound_window, "ORIGINAL_WINDOW_DRIFT")
    if reference:
        require(commit["members"]["window.parquet"] == bound_window, "REFERENCE_WINDOW_DRIFT")
    else:
        opened = next(row for row in gate["rows"] if row["bucket"] == bucket)
        require(opened["valid_window"] == bound_window and opened["expected_keys"] == commit["keys"] and
                result["parent_cache"] == {"mode": "OWN_WINDOW_ONLY", "body_opens": 0, "bytes": 0} and
                result["original_source_reads"] == result["effect_calls"] == 0 and not result["differences"],
                "RECOVERY_REUSED_WINDOW_OR_SOURCE_SCOPE_MISMATCH")
        for item in opened["manifest_and_oracle"]:
            require(digest(Path(item["path"])) == {k: item[k] for k in ("sha256", "bytes")},
                    "ORIGINAL_WINDOW_METADATA_DRIFT")

    source = ORIGINAL.read_bytes()
    require(sha256(source).hexdigest() == ORIGINAL_DIGEST, "ORIGINAL_INDEPENDENT_CHECKER_DRIFT")
    code = source.decode()
    imports = code[:code.index("r=Path.cwd()")]
    logic = code[code.index("for name,pin in m['members'].items():"):code.index("with receipt_path.open('x')")]
    for old, new in (("p/'run1'/name", "output/name"), ("p/'run1/result.json'", "output/'result.json'"),
                     ("p/'run1/window.parquet'", "window")):
        require(logic.count(old) == 1, "ORIGINAL_CHECKER_ROUTING_DRIFT")
        logic = logic.replace(old, new)
    scope = dict(output=output, window=window, m=commit, s=plan, expected_bucket=expected,
                 expected_natives=natives, bucket_id=bucket)
    exec(compile(imports + logic, str(ORIGINAL), "exec"), scope)
    return scope["out"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bucket", type=int)
    parser.add_argument("--reference", action="store_true")
    args = parser.parse_args()
    require(__debug__, "ORIGINAL_ASSERTIONS_MUST_BE_ENABLED")
    result = verify(args.bucket, args.reference)
    if args.reference:
        previous = CONTROL / "C100递归77桶19中控独立验收_v1.json"
        require(result == read(previous), "REFERENCE_RECEIPT_REPLAY_MISMATCH")
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
