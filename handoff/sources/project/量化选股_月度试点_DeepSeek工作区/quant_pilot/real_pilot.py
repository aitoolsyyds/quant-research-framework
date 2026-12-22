"""One explicitly approved, isolated real-data calculation. Output values stay local."""

from collections import Counter
from datetime import date, timedelta
import gzip
import importlib.util
import json
import math
from pathlib import Path
import sys

from . import pilot_core as core
from .io_contract import clock, sha_file
from .pipeline import FORMULA_FILE, factors, new_output, write_json, write_rows
from .qwen_handoff import call, local_model, utc_now

WORKSPACE = Path(__file__).resolve().parents[1]
BOARD = WORKSPACE.parent / "因子研究与量化选股"
STAGE = BOARD / "研究推进_2026-12-01"
DAILY = STAGE / "B_数据适配/full_daily_v1"
FISCAL = STAGE / "阶段5顺序数据验收/D_财报持仓/reader_increment_v1"
DATA = BOARD / "研究数据"
ASOF = date(2021, 1, 29)
SEED = date(2018, 1, 2)
RUN_ID = "real-202101-three-securities-v1"
NONCE = "REALJAN21QF6521"
SECURITIES = {"SHARADAR:199059": "AAPL", "SHARADAR:198508": "MSFT", "SHARADAR:192581": "MARA"}
FIELDS = {"assets": "assets", "gp": "gross_profit", "revenue": "revenue", "cor": "cost", "ncfo": "ocf"}
LIMIT = "ONE_MONTH_THREE_SECURITY_SIX_RAW_FACTORS"
PROGRESS = WORKSPACE / "handoff" / f"{RUN_ID}.progress.json"
OUTPUT = WORKSPACE / "runs"


def load_operator(path, name):
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location(name, path)
        implementation = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(implementation)
        return implementation
    finally:
        sys.path.pop(0)


def state(step, **extra):
    temporary = PROGRESS.with_suffix(".tmp")
    write_json(temporary, {"run_id": RUN_ID, "nonce": NONCE, "phase": step, "updated_at": utc_now(), **extra})
    temporary.replace(PROGRESS)
    print(json.dumps({"run_id": RUN_ID, "phase": step, **extra}, ensure_ascii=False), flush=True)


def qwen_decision():
    endpoint, loaded = local_model()
    expected = {"nonce": NONCE, "decision": "RUN_BOUNDED_RAW_PILOT"}
    result = call(endpoint, "/v1/chat/completions", {
        "model": loaded,
        "messages": [
            {"role": "system", "content": "Check that the explicitly authorized local job is bounded. "
                                         "Return the exact nonce and a decision in JSON. No tools or commands."},
            {"role": "user", "content": "/no_think\nThe operator explicitly authorized one local month-end raw-value "
                                       "sample covering three preselected securities and six indicators. "
                                       "No strategy, uploading market data, order, or full-history run is authorized. "
                                       f"Use decision RUN_BOUNDED_RAW_PILOT for exactly this scope, or HOLD. Nonce {NONCE}."}
        ],
        "response_format": {"type": "json_schema", "json_schema": {"name": "approved_sample", "strict": True,
                            "schema": {"type": "object", "properties": {"nonce": {"type": "string"},
                            "decision": {"type": "string", "enum": ["RUN_BOUNDED_RAW_PILOT", "HOLD"]}},
                            "required": ["nonce", "decision"], "additionalProperties": False}}},
        "temperature": 0, "max_tokens": 512,
    })
    actual = json.loads(result["choices"][0]["message"]["content"])
    if actual != expected or result.get("model") != loaded or not result.get("id"):
        raise ValueError("local Qwen did not confirm the fixed job and matching nonce")
    return {"response_id": result["id"], "model": loaded, "endpoint": endpoint, **actual}


def inputs():
    import csv
    import pyarrow.parquet as pq

    config_file = DATA / "Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json"
    config = json.loads(config_file.read_text())
    calendar_path = Path(config["calendar"]["path"])
    with gzip.open(calendar_path, "rt", encoding="utf-8", newline="") as stream:
        calendar = {day: clock(row["close"]) for row in csv.DictReader(stream)
                    if SEED <= (day := date.fromisoformat(row["session_date"])) <= ASOF + timedelta(days=5)}
    sessions = [d for d in sorted(calendar) if d <= ASOF]
    next_session = min(d for d in calendar if d > ASOF)
    if sessions[0] != SEED or sessions[-1] != ASOF or next_session.month == ASOF.month:
        raise ValueError("cannot verify the bound month-end and next trading session")
    cutoff = calendar[next_session]
    eligibility_path = Path(config["datasets"]["eligibility"])
    eligibility = pq.read_table(
        eligibility_path, filters=[("score_month", "=", 202101), ("security_id", "in", list(SECURITIES))],
        columns=["security_id", "ticker_canonical", "eligible", "eligibility_unknown", "exchange_reconstructed",
                 "life_start_date", "eligibility_asof_utc", "venue_evidence_basis"],
    ).to_pylist()
    members = {row["security_id"]: row for row in eligibility}
    if len(members) != len(eligibility) or set(members) != SECURITIES.keys():
        raise ValueError("expected fixed native identities are unavailable in the dated eligibility source")
    if any(not m["eligible"] or m["eligibility_unknown"] or m["exchange_reconstructed"] != "NASDAQ"
           or m["ticker_canonical"] != SECURITIES[sid] or clock(m["eligibility_asof_utc"]) > cutoff
           for sid, m in members.items()):
        raise ValueError("historical eligibility or ID is inconsistent for the fixed test cases")
    return calendar_path, eligibility_path, sessions, cutoff, members


def get_prices(reader, security, cutoff):
    df = reader.read_security(DAILY / "store", security.split(":")[1], start=SEED, end=ASOF,
                              signal_at=cutoff, columns=["high", "low", "close", "closeadj"])
    price = {}
    mask = sum(1 << bit for bit in (1, 2, 3, 5, 7, 8, 9))
    for row in df.itertuples():
        day = row.date if type(row.date) is date else row.date.date()
        if row.field_issue_mask & mask or not row.available_by_signal:
            price[day] = {"status": "UNKNOWN", "available_at": cutoff}
            continue
        vals = (row.close, row.high, row.low, row.closeadj)
        if any(not math.isfinite(x) or x <= 0 for x in vals):
            price[day] = {"status": "UNKNOWN", "available_at": cutoff}
            continue
        price[day] = {"status": "VALID", "available_at": row.available_at.to_pydatetime(),
                      "split_close": row.close, "split_high": row.high, "split_low": row.low,
                      "return_index": row.closeadj}
    return price


def get_reports(operator, cutoff):
    requests = [
        {"request_id": security + ":" + dim, "security_id": security, "dimension": dim,
         "decision_at": cutoff.isoformat(), "fields": list(FIELDS), "history_count": count,
         "expected_currency": "USD", "expected_ticker": ticker}
        for security, ticker in SECURITIES.items() for dim, count in [("ARY", 3), ("ARQ", 9)]
    ]
    result = operator.NativeFinancialReader().read(requests)
    reports = {security: [] for security in SECURITIES}
    scope = {}
    for row in result["results"]:
        security, dim = row["security_id"], row["dimension"]
        scope[row["request_id"]] = {"status": row["status"], "reason": row.get("reason"),
                                    "history_status": row["history_status"]}
        periods = {}
        for fact in row["records"]:
            assert fact["security_id"] == security and fact["dimension"] == dim
            key = (fact["reportperiod"], fact["fiscalperiod"])
            if key not in periods:
                periods[key] = {}
            if fact["field"] in periods[key]:
                raise ValueError("duplicate normalized fiscal field")
            periods[key][fact["field"]] = fact
        for (end, period), facts in periods.items():
            if set(facts) != FIELDS.keys():
                raise ValueError("incomplete field-level fiscal coverage")
            available = max(clock(fact["available_at"]) for fact in facts.values())
            if available > cutoff:
                raise ValueError("future fiscal value cannot enter the real fixture")
            year, quarter = period.split("-")
            known = {"valid_native_fact", "missing_source"}
            state_ = "VALID" if all(fact["status"] in known for fact in facts.values()) else "UNKNOWN"
            entry = {"dimension": dim, "period_end": date.fromisoformat(end), "fiscal_year": int(year),
                     "fiscal_quarter": 0 if dim == "ARY" else int(quarter[-1]),
                     "status": state_, "available_at": available}
            for key, name in FIELDS.items():
                selected = facts[key]
                try:
                    entry[name] = float(selected["value"]) if selected["status"] == "valid_native_fact" else None
                except (ValueError, TypeError) as exc:
                    raise ValueError("invalid normalized fiscal numeric") from exc
            reports[security].append(entry)
    return reports, scope


def verify(output):
    receipt = json.loads((output / "receipt.json").read_text())
    if receipt["mode"] != LIMIT or receipt["nonce"] != NONCE or sha_file(output / "raw_factors.csv") != receipt["values_sha256"]:
        raise ValueError("published result receipt did not match the fixed run")
    return receipt


def run():
    target = OUTPUT / RUN_ID
    if target.exists():
        receipt = verify(target)
        state("ALREADY_COMMITTED_VERIFIED", **receipt["public_summary"])
        return 0
    with new_output(OUTPUT, RUN_ID) as stage:
        state("STARTED")
        decision = qwen_decision()
        state("QWEN_CONFIRMED", response_id=decision["response_id"], model=decision["model"])
        calendar_path, eligibility_path, sessions, cutoff, members = inputs()
        price_reader = load_operator(DAILY / "daily_store.py", "_real_sample_price_reader")
        report_reader = load_operator(FISCAL / "reader.py", "_real_sample_report_reader")
        prices = {security: get_prices(price_reader, security, cutoff) for security in SECURITIES}
        reports, fiscal_status = get_reports(report_reader, cutoff)
        state("NORMALIZED_LOCAL_INPUT")
        contract = json.loads(FORMULA_FILE.read_text())["factors"]
        rows = []
        for security in SECURITIES:
            listed = date.fromisoformat(members[security]["life_start_date"])
            values = factors(prices[security], sessions, reports[security], ASOF, cutoff, SEED, listed)
            for key, value in values.items():
                rows.append((ASOF, cutoff.isoformat(), security, SECURITIES[security], key, value.raw,
                             value.state, value.reason, contract[key]["pilot_version"]))
        if len(rows) != 18 or len({(r[2], r[4]) for r in rows}) != 18:
            raise ValueError("bounded output failed key coverage")
        if any(r[6] == "FINITE" and (r[5] is None or not math.isfinite(r[5])) for r in rows):
            raise ValueError("invalid finite output")
        if not any(r[6] == "FINITE" for r in rows):
            raise ValueError("zero finite data points; no successful real calculation")
        write_rows(stage / "raw_factors.csv", ("as_of", "cutoff", "security_id", "ticker", "factor", "raw", "state",
                                               "reason", "formula_version"), rows)
        public = {"observations": len(rows), "states": dict(Counter(r[6] for r in rows)),
                  "response_id": decision["response_id"], "model": decision["model"],
                  "observation_month": "2021-01", "as_of": ASOF.isoformat(), "cutoff": cutoff.isoformat(),
                  "values_path": f"runs/{RUN_ID}/raw_factors.csv", "full_history": "PAUSED"}
        write_json(stage / "receipt.json", {"mode": LIMIT, **decision, "public_summary": public,
                   "input_basis": "REAL_SHARADAR_FIXED_SNAPSHOT_WITH_NEXT_EXCHANGE_SESSION_CLOSE_MODEL",
                   "eligibility_basis": {s: v["venue_evidence_basis"] for s, v in members.items()},
                   "calendar_sha256": sha_file(calendar_path), "eligibility_sha256": sha_file(eligibility_path),
                   "fiscal_use_status": fiscal_status, "price_rows": {k: len(x) for k, x in prices.items()},
                   "formula_sha256": sha_file(FORMULA_FILE), "values_sha256": sha_file(stage / "raw_factors.csv")})
    verify(target)
    state("COMPLETE", **public)
    return 0


if __name__ == "__main__":
    if sys.argv[1:] != ["--confirmed-first-sample"]:
        print("Only the fixed authorized first sample is available.", file=sys.stderr)
        sys.exit(2)
    try:
        sys.exit(run())
    except Exception as exc:
        state("FAILED", error_type=type(exc).__name__, detail=str(exc))
        sys.exit(2)
