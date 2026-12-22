"""Independent artifact readback and focused score/target boundary checks."""
from argparse import ArgumentParser
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory

import pandas as pd
from jsonschema import Draft202012Validator, FormatChecker

from selection import (
    CONTRACT, HERE, PROJECT, Rejected, SCORE_COLUMNS, build_target, checked_bytes, dump, file_sha,
    instant, ranked, read_json, receive_scores, require,
)


def verify_candidates(candidates, reproduction):
    original = {p.name: p.read_bytes() for p in candidates.glob("*.json")}
    reproduced = {p.name: p.read_bytes() for p in reproduction.glob("*.json")}
    require(len(original) == 7 and original == reproduced, "REPLAY_DIFFERS")
    schema = read_json(HERE / "target.schema.json")
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    score_input = read_json(CONTRACT)["inputs"]["scores"]
    checked_bytes(score_input)
    receipts = read_json(candidates / "receipts.json")
    distinct_ids = set()
    windows = {"202104": "2021-05-03T13:30:00+00:00",
               "202105": "2021-06-01T13:30:00+00:00",
               "202106": "2021-07-01T13:30:00+00:00"}
    cohort_sets = {}
    for receipt in receipts:
        factor, period = receipt["factor_id"], receipt["period_id"]
        document = read_json(candidates / f"{factor}-{period}.json")
        validator.validate(document)
        target = document["target"]
        target_digest = sha256(json.dumps(
            target, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        require(target_digest == document["target_id"] and target_digest not in distinct_ids,
                "TARGET_ID_CONFLICT")
        distinct_ids.add(target_digest)
        cohort = pd.read_parquet(score_input["path"], filters=[("period_id", "==", period),
                                                                  ("factor_id", "==", factor)])
        expected = cohort.sort_values(["score", "security_id"], ascending=[False, True]).iloc[:10]
        expected_weights = list(zip(expected.security_id, expected.score, strict=True))
        actual_weights = [(entry["security_id"], float(entry["score"])) for entry in target["positions"]]
        require(actual_weights == expected_weights
                and [entry["rank"] for entry in target["positions"]] == list(range(1, 11)),
                "INDEPENDENT_TOP_K_MISMATCH")
        cohort_sets[(factor, period)] = set(expected.security_id)
        weights = sum(Decimal(entry["target_weight"]) for entry in target["positions"])
        require(weights == Decimal("1.0") and Decimal(target["cash_weight"]) == 0, "WEIGHTS_DONT_SUM")
        require(target["bindings"] == receipt["bindings"] and target["batch_id"] == receipt["batch_id"],
                "INTAKE_TARGET_BINDING_LOST")
        require(instant(target["decision_at"]) < instant(target["earliest_execution_at"])
                < instant(target["expires_at"]), "TARGET_WINDOW_MISMATCH")
        require(target["earliest_execution_at"] == windows[period], "EXPECTED_FIRST_SESSION_MISMATCH")
    return {
        "candidate_documents": len(distinct_ids), "byte_identical_replay_files": len(original),
        "independent_top_k_comparisons": sum(map(len, cohort_sets.values())),
        "score_rows": sum(row["valid_score_count"] for row in receipts),
        "second_factor_overlaps_with_primary_by_period": {
            p: len(cohort_sets["Mom12m", p] & cohort_sets["AssetGrowth", p]) for p in windows
        },
    }


def verify_boundaries():
    meta = {
        "batch_id": "test:example:202105", "period_id": "202105", "factor_id": "example",
        "definition_version": "example_v1", "signal_available_at": "2021-05-28T20:00:01+00:00",
        "batch_status": "COMPLETE_NONEMPTY", "complete_batch": True, "rows": 3,
        "eligible_denominator": 4, "eligible_without_valid_score": 1,
    }
    entry = {**meta, "status": meta["batch_status"]}
    ids = {"SHARADAR:1", "SHARADAR:2", "SHARADAR:3", "SHARADAR:4"}
    moment = instant(meta["signal_available_at"])
    header = ",".join(SCORE_COLUMNS) + "\n"
    lines = [f"202105,SHARADAR:{i},example,example_v1,{meta['signal_available_at']},{val}\n"
             for i, val in [(3, "-0.5"), (1, "0"), (2, "0")]]
    raw = (header + "".join(lines)).encode()
    reversed_raw = (header + "".join(reversed(lines))).encode()
    scores = receive_scores(entry, meta, raw, ids, moment, historical_percentile=False)
    reversed_scores = receive_scores(entry, meta, reversed_raw, ids, moment, historical_percentile=False)
    expected = ["SHARADAR:1", "SHARADAR:2", "SHARADAR:3"]
    require(ranked(scores, 10) == ranked(reversed_scores, 10) == expected,
            "ZERO_NEGATIVE_OR_TIE_REGRESSION")
    policy = read_json(HERE / "policy.json")
    session = ("2021-06-01", instant("2021-06-01T13:30:00Z"), instant("2021-06-01T20:00:00Z"))
    require(Decimal(build_target(meta, scores, session, policy, {})["target"]["cash_weight"]) ==
            Decimal("0.70"), "UNFILLED_SLOTS_DONT_RETAIN_CASH")
    empty = {**meta, "rows": 0, "batch_status": "COMPLETE_EMPTY", "eligible_without_valid_score": 4}
    got_empty = receive_scores({**empty, "status": "COMPLETE_EMPTY"}, empty, header.encode(),
                               ids, moment, historical_percentile=False)
    require(not got_empty and build_target(empty, got_empty, session, policy, {})["status"] ==
            "NO_TARGET", "COMPLETE_EMPTY_MUST_NOT_SIGNAL_EXIT")
    cases = {
        "missing_batch": (None, meta, raw, moment, "MISSING_BATCH"),
        "partial_batch": (entry, meta, raw.replace(lines[0].encode(), b""), moment, "BATCH_COVERAGE_MISMATCH"),
        "nonfinite": (entry, meta, raw.replace(b",-0.5", b",NaN"), moment, "NONFINITE_SCORE"),
        "future_score": (entry, meta, raw, instant("2021-05-28T20:00:00Z"), "FUTURE_SCORE"),
        "duplicate": (entry, meta, raw.replace(b"SHARADAR:3", b"SHARADAR:2"), moment, "DUPLICATE_SECURITY"),
        "version": (entry, meta, raw.replace(b"example_v1", b"example_v2"), moment, "SCORE_VERSION_MISMATCH"),
        "unknown_security": (entry, meta, raw.replace(b"SHARADAR:3", b"SHARADAR:99"), moment,
                             "INELIGIBLE_OR_UNKNOWN_SECURITY"),
        "outcome_column": (entry, meta, raw.replace(b",score\n", b",score,forward_return\n"), moment,
                           "SCORE_SCHEMA_MISMATCH"),
        "naive_time": (entry, meta, raw.replace(b"+00:00", b""), moment,
                       "TIMESTAMP_REQUIRES_UTC_OFFSET"),
        "undeclared_direction_domain": (entry, meta, raw, moment, "INVALID_PERCENTILE"),
    }
    rejections = {}
    for label, (batch, metadata, records, decision, error) in cases.items():
        try:
            receive_scores(batch, metadata, records, ids, decision,
                           historical_percentile=label == "undeclared_direction_domain")
        except Rejected as actual:
            require(str(actual) == error, f"{label}: WRONG_REJECTION {actual}")
            rejections[label] = str(actual)
        else:
            raise AssertionError(f"{label}: EXPECTED_REJECTION")
    with TemporaryDirectory(dir=HERE, prefix=".binding-check-") as folder:
        content = Path(folder) / "changed.csv"
        content.write_bytes(raw + b"tamper")
        try:
            checked_bytes({"path": str(content), "sha256": sha256(raw).hexdigest()})
        except Rejected as error:
            require(str(error) == "CONTENT_BINDING_MISMATCH", "WRONG_TAMPER_REJECTION")
            rejections["same_batch_id_mutated_content"] = str(error)
        else:
            raise AssertionError("MUTATED_CONTENT_ACCEPTED")
    return {"accepted_zero_and_negative": True, "deterministic_ties": True,
            "complete_empty_no_target": True, "partial_stock_scores_no_fill": True,
            "unused_slots_cash": "0.70", "rejections": rejections}


def verify_03(candidates):
    target = candidates / "Mom12m-202105.json"
    p1 = PROJECT / "03_风控与交易执行/V1.2自有模拟/paper_ledger.py"
    specs = [(p1, "intent", 1, [])]
    continuous = HERE.parent / "execution/continuous_paper.py"
    market = continuous.with_name("market_fixture.json")
    if continuous.is_file() and market.is_file():
        specs.append((continuous, "execution_intent", 2,
                      ["--market", str(market), "--market-sha256", file_sha(market), "--context", "day1"]))
    attempted = []
    with TemporaryDirectory(dir=HERE, prefix=".03-reject-") as folder:
        for module, table, exit_code, extra in specs:
            db = Path(folder) / f"{module.stem}.sqlite3"
            command = [sys.executable, "-B", str(module), "--db", str(db), "submit", "--target",
                       str(target), *extra]
            module_sha = file_sha(module)
            process = subprocess.run(command, capture_output=True, text=True, check=False)
            require(process.returncode == exit_code and
                    "TARGET_CONTENT_MISMATCH" in process.stderr and not process.stdout.strip(),
                    f"UNEXPECTED_REAL_CANDIDATE_03_RESPONSE {process.stderr}")
            require(file_sha(module) == module_sha, "03_SOURCE_CHANGED_DURING_CHECK")
            with sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True) as source:
                intents = source.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            require(intents == 0, "03_REGISTERED_AN_INTENT_FOR_UNBOUND_TARGET")
            attempted.append({"entry": str(module.relative_to(PROJECT)), "entry_sha256": module_sha,
                              "target_sha256": file_sha(target), "exit_code": process.returncode,
                              "reason": "TARGET_CONTENT_MISMATCH", "stored_intents": intents,
                              "command": [item.replace(str(db), "{isolated_empty_sqlite}") for item in command]})
    return attempted


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--candidates", type=Path, required=True)
    parser.add_argument("--reproduction", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    require(args.output.resolve().parent == HERE, "OUTPUT_MUST_STAY_IN_SELECTION")
    evidence = {
        "status": "PASS_RESEARCH_TARGET_AND_03_REJECTION",
        "independent_readback": verify_candidates(args.candidates, args.reproduction),
        "boundary_fixtures": verify_boundaries(),
        "actual_03_responses": verify_03(args.candidates),
    }
    with args.output.open("x") as stream:
        json.dump(evidence, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
