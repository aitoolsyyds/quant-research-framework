"""Receive bound scores and build replay candidates without opening outcome files."""
from argparse import ArgumentParser
import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import gzip
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import re

import pandas as pd


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[3]
AREA = PROJECT / "因子研究与量化选股"
OWNER = AREA / "中控/新中控接手_2026-12-01"
HISTORY = AREA / "研究推进_2026-12-01"
EXPORT = HISTORY / "C_程序规则/score_handoff_v1/export"
C = HISTORY / "C_程序规则/implementation_v2"
D = HISTORY / "D_首批指标计算"
CONTRACT = OWNER / "首批正式执行合同_v1.json"
POLICY = HERE / "policy.json"
PRODUCER_SHA = "12d34f8afc7ec5725208a85cfd8fc744d5d61b90c46798c9c4f18755aca9e315"
CONTRACT_SHA = "b0dd8e477b81c9eb7976806dd47f8c6271c6825225ad296aeb9d69efe1eb73ba"
PRODUCER_BINDINGS_SHA = "e513230718f80bbc3429ac0b7e00544d285bc2146c03991bfc3a3b52d0065717"
SCORE_COLUMNS = ["period_id", "security_id", "factor_id", "definition_version",
                 "signal_available_at", "score"]
SECURITY_ID = re.compile(r"SHARADAR:[1-9][0-9]*")


class Rejected(ValueError):
    pass


def require(ok, reason):
    if not bool(ok):
        raise Rejected(reason)


def read_json(path):
    return json.loads(path.read_bytes())


def digest(raw):
    return sha256(raw).hexdigest()


def file_sha(path):
    return digest(path.read_bytes())


def body_sha(body):
    return digest(json.dumps(body, sort_keys=True, separators=(",", ":")).encode())


def checked_bytes(ref, expected_path=None):
    path = Path(ref["path"])
    require(expected_path is None or path.resolve() == expected_path.resolve(), "PATH_BINDING_MISMATCH")
    try:
        raw = path.read_bytes()
    except FileNotFoundError as error:
        raise Rejected("MISSING_BATCH_ARTIFACT") from error
    require(digest(raw) == ref["sha256"] and len(raw) == ref.get("bytes", len(raw)),
            "CONTENT_BINDING_MISMATCH")
    return raw


def instant(text):
    value = datetime.fromisoformat(text)
    require(value.utcoffset() == timedelta(0), "TIMESTAMP_REQUIRES_UTC_OFFSET")
    return value.astimezone(timezone.utc)


def load_source():
    require(file_sha(CONTRACT) == CONTRACT_SHA, "FROZEN_CONTRACT_MISMATCH")
    contract = read_json(CONTRACT)
    freeze = json.loads(checked_bytes(contract["controller_freeze"]))
    payload = {key: value for key, value in contract.items() if key != "controller_freeze"}
    require(freeze["status"] == "PASS_FROZEN_FOR_FORMAL_RESEARCH"
            and freeze["contract_sha256"] == digest(json.dumps(
                payload, sort_keys=True, ensure_ascii=False).encode()), "FROZEN_RECEIPT_MISMATCH")
    require(file_sha(EXPORT / "manifest.json") == PRODUCER_SHA, "PRODUCER_MANIFEST_MISMATCH")
    require(file_sha(EXPORT / "input_bindings.json") == PRODUCER_BINDINGS_SHA,
            "PRODUCER_INPUT_BINDINGS_MISMATCH")
    refs = read_json(EXPORT / "input_bindings.json")
    cal = csv.DictReader(StringIO(gzip.decompress(checked_bytes(refs["calendar"])).decode()))
    sessions = [(row["session_date"], instant(row["open"]), instant(row["close"])) for row in cal]
    require(all(a[0] < b[0] for a, b in zip(sessions, sessions[1:])), "INVALID_SESSION_ORDER")
    batches = {(item["factor_id"], item["period_id"]): item
               for item in read_json(EXPORT / "manifest.json")["batches"]}
    schedule = {(item["factor_id"], item["period_id"]): instant(item["signal_available_at"])
                for item in contract["schedule"]}
    require(len(batches) == len(schedule) == 384 and batches.keys() == schedule.keys(),
            "BATCH_SCHEDULE_MISMATCH")
    scores_ref = contract["inputs"]["scores"]
    eligibility_ref = contract["inputs"]["eligibility"]
    checked_bytes(scores_ref)
    checked_bytes(eligibility_ref)
    return contract, refs, sessions, batches, schedule


def parse_scores(raw, ids, metadata, *, historical_percentile):
    """Common finite-score check; the bound historical percentile adds its own domain."""
    records = csv.DictReader(StringIO(raw.decode(), newline=""))
    require(records.fieldnames == SCORE_COLUMNS, "SCORE_SCHEMA_MISMATCH")
    result = {}
    signal = instant(metadata["signal_available_at"])
    for row in records:
        require(None not in row and all(value is not None for value in row.values()),
                "SCORE_ROW_SHAPE_MISMATCH")
        key = row["security_id"]
        require(SECURITY_ID.fullmatch(key) and key in ids, "INELIGIBLE_OR_UNKNOWN_SECURITY")
        require(key not in result, "DUPLICATE_SECURITY")
        require(all(row[field] == metadata[field] for field in
                    ("period_id", "factor_id", "definition_version")), "SCORE_VERSION_MISMATCH")
        require(instant(row["signal_available_at"]) == signal, "SCORE_CLOCK_MISMATCH")
        score = Decimal(row["score"])
        require(score.is_finite(), "NONFINITE_SCORE")
        require(not historical_percentile or 0 < score <= 1, "INVALID_PERCENTILE")
        result[key] = score
    return result


def receive_scores(entry, metadata, raw, ids, decision, *, historical_percentile=True):
    require(entry is not None, "MISSING_BATCH")
    require(metadata["complete_batch"] is True, "INCOMPLETE_BATCH")
    require(all(entry[field] == metadata[field] for field in
                ("batch_id", "rows", "period_id", "factor_id", "definition_version"))
            and entry["status"] == metadata["batch_status"], "BATCH_METADATA_MISMATCH")
    require(instant(metadata["signal_available_at"]) <= decision, "FUTURE_SCORE")
    scores = parse_scores(raw, ids, metadata, historical_percentile=historical_percentile)
    state = "COMPLETE_NONEMPTY" if scores else "COMPLETE_EMPTY"
    require(metadata["batch_status"] == state and metadata["rows"] == len(scores)
            and metadata["eligible_denominator"] == len(ids)
            and metadata["eligible_without_valid_score"] == len(ids) - len(scores),
            "BATCH_COVERAGE_MISMATCH")
    return scores


def ranked(scores, count):
    return sorted(scores, key=lambda key: (-scores[key], key))[:count]


def build_target(metadata, scores, session, policy, bindings):
    if not scores:
        return {"status": "NO_TARGET", "reason": "COMPLETE_EMPTY", "batch_id": metadata["batch_id"]}
    selected = ranked(scores, policy["top_k"])
    slot = Decimal(1) / Decimal(policy["top_k"])
    weights = [{"security_id": key, "rank": number, "score": str(scores[key]),
                "target_weight": str(slot)}
               for number, key in enumerate(selected, 1)]
    opening, closing = session[1:]
    decision = instant(metadata["signal_available_at"])
    body = {
        "schema_version": "V1.2.02.historical_target.v1",
        "publisher": "02", "scope": "historical_research_only",
        "target_kind": "PORTFOLIO_WEIGHTS",
        "batch_id": metadata["batch_id"], "period_id": metadata["period_id"],
        "factor_id": metadata["factor_id"], "definition_version": metadata["definition_version"],
        "strategy_id": f"fixture:{policy['policy_id']}:{metadata['factor_id']}",
        "decision_at": decision.isoformat(), "earliest_execution_at": opening.isoformat(),
        "expires_at": closing.isoformat(), "session_date": session[0],
        "currency": policy["currency"], "positions": weights,
        "cash_weight": str(Decimal(1) - slot * len(selected)), "bindings": bindings,
        "execution_binding": {
            "account_id": None, "position_snapshot_id": None, "effective_config_id": None,
            "judgment_version": None, "price_conditions": None, "authoritative_nav": None,
            "status": "REQUIRES_REAL_HISTORICAL_EXECUTION_CONTEXT",
        },
    }
    return {"status": "TARGET", "target_id": body_sha(body), "target": body}


def build_candidates():
    contract, refs, sessions, batches, schedule = load_source()
    policy = read_json(POLICY)
    require(policy["top_k"] == 10 and policy["scope"] == "historical_research_only"
            and policy["order_authorization"] is False and policy["use_prior_target_as_position"] is False,
            "UNSUPPORTED_FIXTURE_POLICY")
    spec = json.loads(checked_bytes(refs["D_factor_specs"]))["factors"]
    score_path = contract["inputs"]["scores"]["path"]
    eligibility_path = contract["inputs"]["eligibility"]["path"]
    output = []
    for period in policy["periods"]:
        require(contract["time_blocks"]["validation"][0] <= period <=
                contract["time_blocks"]["validation"][1], "OUTSIDE_BOUND_VALIDATION_WINDOW")
        eligibility = pd.read_parquet(eligibility_path, columns=["security_id"],
                                      filters=[("score_month", "==", int(period)), ("eligible", "==", True)])
        ids = set(eligibility.security_id)
        require(len(ids) == len(eligibility) and all(SECURITY_ID.fullmatch(key) for key in ids),
                "ELIGIBILITY_KEYS_INVALID")
        canonical = pd.read_parquet(score_path, filters=[("period_id", "==", period)])
        begin = next(i for i, day in enumerate(sessions) if day[0].replace("-", "").startswith(period))
        last = next(i for i in range(begin + 1, len(sessions))
                    if not sessions[i][0].replace("-", "").startswith(period)) - 1
        session = sessions[last + 1]
        decision = sessions[last][2] + timedelta(seconds=1)
        for factor in policy["factors"]:
            key = (factor, period)
            entry = batches.get(key)
            require(entry is not None and key in schedule, "MISSING_BATCH")
            folder = EXPORT / "batches" / factor / period
            meta = json.loads(checked_bytes(entry["metadata"], folder / "metadata.json"))
            raw = checked_bytes(meta["files"]["scores.csv"], folder / "scores.csv")
            require(meta["source_ref"]["sha256"] == contract["inputs"]["scores"]["sha256"]
                    and meta["universe_version"] == "conditional_native_Nasdaq_common_v2_via_v2.1"
                    and meta["definition_version"] == spec[factor]["definition_version"]
                    and meta["raw_factor_direction"] == spec[factor]["direction"]
                    and meta["export_score_direction"] == "HIGHER_IS_PREFERRED_ALREADY_ORIENTED",
                    "FACTOR_DEFINITION_OR_DIRECTION_MISMATCH")
            require(decision == schedule[key] == instant(meta["signal_available_at"])
                    and decision == instant(meta["effective_from"])
                    and session[1] == instant(meta["earliest_execution_at"])
                    and session[0] == meta["earliest_execution_session_date"]
                    and decision < session[1] < session[2], "SESSION_CLOCK_MISMATCH")
            scores = receive_scores(entry, meta, raw, ids, decision)
            canonical_rows = canonical.loc[canonical.factor_id.eq(factor)]
            canon_scores = dict(zip(canonical_rows.security_id, canonical_rows.score, strict=True))
            require(len(canon_scores) == len(canonical_rows) == len(scores)
                    and {key: float(value) for key, value in scores.items()} == canon_scores
                    and canonical_rows.signal_available_at.map(instant).eq(decision).all(),
                    "CANONICAL_SCORE_MISMATCH")
            bindings = {
                "score_csv_sha256": digest(raw), "batch_metadata_sha256": entry["metadata"]["sha256"],
                "score_manifest_sha256": PRODUCER_SHA, "formal_contract_sha256": CONTRACT_SHA,
                "eligibility_sha256": contract["inputs"]["eligibility"]["sha256"],
                "session_calendar_sha256": refs["calendar"]["sha256"],
                "selection_policy_sha256": file_sha(POLICY),
            }
            receipt = {
                "consumer": "S04-01", "batch_id": meta["batch_id"], "factor_id": factor,
                "period_id": period, "batch_status": meta["batch_status"],
                "eligible_total": len(ids), "valid_score_count": len(scores),
                "eligible_without_score": len(ids) - len(scores),
                "decision_at": decision.isoformat(), "earliest_execution_at": session[1].isoformat(),
                "selected_count": min(len(scores), policy["top_k"]),
                "canonical_score_comparisons": len(canon_scores), "bindings": bindings,
            }
            output.append((receipt, build_target(meta, scores, session, policy, bindings)))
    return output


def dump(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, allow_nan=False, indent=2) + "\n")


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--output", type=Path)
    mode.add_argument("--judgment-card", type=Path)
    mode.add_argument("--etf-research-case")
    mode.add_argument("--etf-simulation-control", help="Read a separately frozen synthetic ETF control.")
    parser.add_argument("--admission-id")
    parser.add_argument("--as-of")
    args = parser.parse_args()
    if args.etf_simulation_control:
        if args.as_of or args.admission_id:
            parser.error("ETF control uses the frozen test clock and test policy")
        from etf_simulation import receive

        try:
            _, result = receive(args.etf_simulation_control)
            status = 0
        except (ValueError, KeyError, TypeError, OSError, ArithmeticError) as error:
            result, status = {"status": "REJECTED", "reason": str(error)}, 2
        print(json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2))
        raise SystemExit(status)
    if args.etf_research_case:
        if not args.as_of or args.admission_id:
            parser.error("--etf-research-case requires --as-of and accepts no --admission-id")
        from etf_intake import receive

        try:
            result, status = receive(PROJECT, args.etf_research_case, args.as_of)
        except (ValueError, KeyError, TypeError, OSError, OverflowError) as error:
            result, status = {"status": "REJECTED", "reason": str(error)}, 2
        print(json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2))
        raise SystemExit(status)
    if args.as_of:
        parser.error("--as-of requires --etf-research-case")
    if args.judgment_card:
        if not args.admission_id:
            parser.error("--judgment-card requires --admission-id")
        from judgment_target import request

        result, status = request(args.judgment_card, args.admission_id, PROJECT, build_candidates)
        print(json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2))
        raise SystemExit(status)
    if args.admission_id:
        parser.error("--admission-id requires --judgment-card")
    require(args.output.resolve().parent == HERE, "OUTPUT_MUST_BE_A_SELECTION_SUBDIRECTORY")
    candidates = build_candidates()
    args.output.mkdir(exist_ok=False)
    dump(args.output / "receipts.json", [receipt for receipt, _ in candidates])
    for receipt, target in candidates:
        dump(args.output / f"{receipt['factor_id']}-{receipt['period_id']}.json", target)
