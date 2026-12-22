"""Resolve the VCKA/VCKAU opening distinction for one frozen 202105 slot."""

import argparse
import ast
import csv
from datetime import date
from decimal import Decimal
from hashlib import file_digest
import json
import os
from pathlib import Path
import subprocess
import sys

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
S = HERE.parent
LANES = S.parent
ROOT = LANES.parents[2]
DATA = ROOT / "因子研究与量化选股/研究数据"
FREE = DATA / "纳斯达克免费数据获取_2026-11-30"
VENDOR = DATA / "Sharadar全历史_2026-12-01"
BASE = S / "increment_and_cost_next_candidate/moderator_readback_0542"
PREV = S / "increment_and_cost_next_candidate/price_gaps_202105_candidate/run_001/RESULT.json"
ASSEMBLER = LANES.parent / "V1.2中控联调/historical_03_to_04.py"
PORTAL = LANES / "portal/performance.py"
SEALED_Q1 = S / "wave35/sec_13f_2021q1.pdf"
SOURCE_RECEIPTS = DATA / "Sharadar研究适用性审查_2026-12-01/derived/source_receipts_snapshot.json"
COMMON, UNIT = "SHARADAR:632914", "SHARADAR:634303"
ENTRY, EXIT = "2021-06-01T13:30:00+00:00", "2021-07-01T13:30:00+00:00"
KIND = "eligible_universe_equal_weight"
CURRENT_ALIASES = ["VCKA", "VCKAU", "VCKAW", "SCLX"]
sys.path[:0] = [str(S / "wave21"), str(S / "wave20"), str(PORTAL.parent), str(ROOT / "03_风控与交易执行/V1.2自有模拟")]
import same_pool as pool
from performance import document, instant, require, benchmark_result, build_report
from historical_portfolio import hash_body, load_book


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as source:
        return {"path": str(path), "bytes": path.stat().st_size, "sha256": file_digest(source, "sha256").hexdigest()}


def filtered(table, columns, filters):
    data, audit = (VENDOR / "clean" / (table + ext) for ext in (".parquet", ".audit.json"))
    source = next(row for row in read(SOURCE_RECEIPTS)["sources"] if row["table"] == table)
    recorded = read(audit)
    require(data.stat().st_size == recorded["parquet_bytes"] and recorded["source_sha256"] == source["sha256"]
            and source["status"] == "DOWNLOADED" and instant(source["completed_at"]) > instant(EXIT), "VERIFIED_PACKAGE_METADATA")
    return pq.read_table(data, columns=columns, filters=filters, use_threads=False, pre_buffer=False).to_pylist(), {
        "declared_original_object": {"path": str(data), "bytes": recorded["parquet_bytes"], "sha256": recorded["parquet_sha256"]},
        "size_revalidated_and_only_named_rows_decoded": True, "normalization_audit": pin(audit),
        "original_archive_actual_download": {"table": table, "sha256": source["sha256"], "received_at": source["completed_at"]}}


def authority():
    pdf = pin(SEALED_Q1)
    require(pdf["sha256"] == "46a5318e425a18a19e043815165d3761bc505b8d07c5e4fadd4567443b2a5927", "LOCAL_SEC_PDF_DRIFT")
    native = subprocess.run(["pdftotext", "-layout", str(SEALED_Q1), "-"], text=True, capture_output=True, check=True, timeout=10)
    lines = [line.strip() for line in native.stdout.splitlines() if "VICKERS VANTAGE CORP I" in line and line.startswith("G9440B ")]
    identities = {''.join(row.split()[:3]): row for row in lines}
    require(set(identities) == {"G9440B107", "G9440B115", "G9440B123"}
            and "SHS" in identities["G9440B107"] and "UNIT" in identities["G9440B123"]
            and "Run Date: 4/2/2021" in " ".join(native.stdout.split()), "EXACT_ORIGINAL_SEC_REPORTING_CLASSES")
    ticks, source = filtered("tickers", ["permaticker", "ticker", "cusips", "exchange", "relatedtickers", "category", "secfilings"],
                             [("ticker", "in", CURRENT_ALIASES), ("table", "==", "stocks")])
    by_symbol = {row["ticker"]: row for row in ticks}
    require(set(by_symbol) == {"VCKAU", "SCLX"} and by_symbol["SCLX"]["permaticker"] == "632914"
            and "VCKA" in by_symbol["SCLX"]["relatedtickers"].split() and "G9440B107" in by_symbol["SCLX"]["cusips"].split()
            and by_symbol["VCKAU"]["permaticker"] == "634303" and by_symbol["VCKAU"]["cusips"] == "G9440B123",
            "PERMANENT_ID_AND_UNIT_SEPARATION_DRIFT")
    manifest = FREE / "form25_manifest.jsonl"
    form = [json.loads(line) for line in manifest.read_bytes().splitlines() if b"0001354457-22-000642" in line and b'"downloaded"' in line]
    require(len(form) == 1 and pin(Path(form[0]["path"]))["sha256"] == form[0]["sha256"]
            and form[0]["fields"]["issuer/cik"] == "0001820190" and form[0]["fields"]["descriptionClassSecurity"].endswith("Unit")
            and instant(form[0]["acceptance_at_utc"]) > instant(EXIT), "FORM25_WRONG_CLASS_OR_TIME")
    return {"historical_identifiers": identities, "proof_archive": pdf, "13F_list_asof": "2021-03-15",
            "printed_run_date": "2021-04-02", "exact_first_public_time": None, "historical_project_received_at": None,
            "licensed_security_master": source, "retrospective_identity_bridge": by_symbol,
            "later_nasdaq_form25_unit_only": {k: form[0][k] for k in ("path", "sha256", "acceptance_at_utc", "downloaded_at_utc", "fields")}}


def sources_and_opens():
    previous = read(PREV)["local_search"]["scope"][COMMON]
    require(previous["local_aliases"] == ["SCLX"] and previous["prior_04_class"]["exit"] == "UNPROVEN_ENTRY_OPEN",
            "PREVIOUS_DECLARED_SEARCH_SCOPE_DRIFT")
    _, _, refs, _, _ = pool.load_inputs()
    days = [date.fromisoformat(t[:10]) for t in (ENTRY, EXIT)]
    quotes = pool.group_table(refs["quotes"], [("permaticker", "in", [632914, 634303]), ("date", "in", days)],
                              ["permaticker", "date", "ticker", "open", "zero_volume", "volume", "field_issue_mask"])
    grid = {(f"SHARADAR:{r['permaticker']}", r["date"].isoformat()): r for r in quotes}
    require(len(grid) == len(quotes), "ORIGINAL_OPEN_GRID_EXACT_PERMANENT_ID")
    ir = ast.parse(ASSEMBLER.read_text())
    prepare = next(n for n in ir.body if isinstance(n, ast.FunctionDef) and n.name == "prepare")
    opening = next(n for n in prepare.body if isinstance(n, ast.FunctionDef) and n.name == "at")
    target = {"Decimal": Decimal, "require": require, "grid": grid}
    exec(compile(ast.Module(body=[opening], type_ignores=[]), str(ASSEMBLER), "exec"), target)
    try:
        target["at"](ENTRY, [COMMON])
    except ValueError as error:
        require(str(error) == "SOURCE_OPEN_UNAVAILABLE", "UNEXPECTED_ORIGINAL_ENTRY_REFUSAL")
        rejection = str(error)
    else:
        raise ValueError("ZERO_VOLUME_MISREAD_AS_ACTUAL_ENTRY")
    require(target["at"](ENTRY, [UNIT]) == {UNIT: "10.22"}
            and target["at"](EXIT, [COMMON]) == {COMMON: "347.55"}, "ORIGINAL_TWO_EXACT_POSITIVE_ROWS_CHANGED")
    rows, frozen = filtered("stocks", ["ticker", "date", "open", "close", "closeunadj", "volume", "lastupdated"],
                           [("ticker", "in", CURRENT_ALIASES), ("date", "in", ["2021-05-28", *[d.isoformat() for d in days]])])
    raw = {(r["ticker"], r["date"]): r for r in rows}
    require(len(raw) == len(rows) and ("VCKA", days[0].isoformat()) not in raw
            and raw["VCKAU", days[0].isoformat()]["volume"] == "151.0"
            and raw["SCLX", days[0].isoformat()]["volume"] == "0.0"
            and raw["SCLX", days[0].isoformat()]["open"] == raw["SCLX", "2021-05-28"]["close"] == "346.5"
            and Decimal(raw["SCLX", "2021-05-28"]["volume"]) > 0, "ARCHIVED_ALIAS_ROW_OR_STALE_PRICE_DRIFT")
    kibot = FREE / "price_manifest.jsonl"
    target_symbols = {v.encode() for v in CURRENT_ALIASES}
    found = []
    for line in kibot.read_bytes().splitlines():
        if not any(b'"symbol": "' + symbol + b'"' in line for symbol in target_symbols):
            continue
        row = json.loads(line)
        if row.get("symbol") in CURRENT_ALIASES and row["status"] == "downloaded":
            found.append(row)
    previous_kibot = previous["alternate_kibot_raw_rows"]["SCLX"][0]
    original_kibot = Path(previous_kibot["original"]["path"])
    match = [row for row in found if row["path"] == str(original_kibot)]
    require(len(match) == 1 and pin(original_kibot) == previous_kibot["original"]
            and match[0]["downloaded_at_utc"] == previous_kibot["receipt"]
            and not set(CURRENT_ALIASES[:-1]).intersection(row["symbol"] for row in found), "EXACT_KIBOT_ALIAS_COVERAGE_CHANGED")
    with original_kibot.open() as f:
        dated = [row for row in csv.DictReader(f, fieldnames=("date", "open", "high", "low", "close", "volume"))
                 if row["date"] in {"06/01/2021", "07/01/2021"}]
    require(dated == previous_kibot["rows"] and dated[0]["volume"] == "27072", "KIBOT_POSITIVE_OTHER_END_DRIFT")
    return {"previous_source": pin(PREV), "original_03_open_function": pin(ASSEMBLER),
            "original_open_refusal_at_required_entry": rejection, "frozen_boundary_projection": refs["quotes"],
            "frozen_observed_rows": [row | {"date": row["date"].isoformat()} for row in quotes],
            "new_named_alias_query_rows": rows, "new_named_alias_query": frozen,
            "wrong_issue": {"identity": UNIT, "cusip": "G9440B123", "date": ENTRY,
                            "ordinary_stock_published_identity": COMMON, "ordinary_cusip": "G9440B107",
                            "own_issue_original_open_probe": "10.22", "own_issue_daily_volume": 151},
            "kibot_exact_matched_symbols": sorted({r["symbol"] for r in found}),
            "kibot_source_manifest": pin(kibot), "kibot_other_end": {"row": dated[0], "original": pin(original_kibot),
                "receipt": previous_kibot["receipt"], "identity_qualified": False, "time_granularity": "vendor_session_date"},
            "stale_value_matches_prior_close": True, "actual_authorized_open_event_at_required_entry": None,
            "historical_project_received_at_for_exact_open": None}


def official_replay():
    source = BASE / "original_202105_benchmark_input.json"
    benchmarks = read(source)
    census = read(BASE / "MOTHER_POOL_UNKNOWN.json")["202105"]["unknown"]
    present = benchmarks[KIND]["periods"][0]["member_gross_returns"]
    missing = sorted(key for key, value in present.items() if value is None)
    require(len(present) == 2913 and missing == sorted(census) and len(missing) == 62 and COMMON in missing,
            "ORIGINAL_62_AND_EXACT_SCOPE_CHANGED")
    out = {}
    for strategy in ["Mom12m", "AssetGrowth"]:
        original = BASE / ("original_202105_" + strategy)
        packet, db, input_, reportfile = [original / name for name in
            ("03_packet_10.json", "ledger_10.sqlite3", "04_input.json", "04_report.json")]
        inputs = [pin(p) for p in (packet, db, input_, reportfile)]
        book = load_book(db, hash_body(read(packet)))
        ledger = read(input_)
        require(document(book)[1] == ledger["source_ledger_sha256"]
                and book["events"][-1]["ledger_id"] == ledger["source_ledger_id"]
                and all(COMMON not in item["positions"] and all(f["security_id"] != COMMON for f in item.get("fills", []))
                        for item in book["events"]), "ORIGINAL_03_CHAIN_OR_UNEXPECTED_TARGET")
        result = build_report(ledger, benchmarks)
        refused = result["benchmarks"][KIND]
        require(result == read(reportfile) and refused == benchmark_result(KIND, benchmarks[KIND], ledger, result["valuations"])
                and refused["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING" and refused["missing_members"] == missing
                and "cumulative_net_return_pct" not in refused and inputs == [pin(p) for p in (packet, db, input_, reportfile)],
                "ORIGINAL_04_FROZEN_REFUSAL_NOT_REPRODUCED")
        out[strategy] = {"source_inputs": inputs, "terminal_03": ledger["source_ledger_id"], "identical_04": True,
                         "seat_fills": 0, "refusal": refused["reason"], "missing_count": len(missing)}
    return {"benchmarks": pin(source), "original_04_entry": pin(PORTAL), "strategies": out, "formal_missing": 62}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output")
    name = parser.parse_args().output
    require(name.startswith("run_") and "/" not in name and ".." not in name, "UNUSED_PRIVATE_OUTPUT_REQUIRED")
    output = HERE / name
    require(sys.flags.isolated and sys.flags.dont_write_bytecode and output.resolve() == output and not output.exists(),
            "PRIVATE_INDEPENDENT_REPLAY_REQUIRED")

    def guard(event, args):
        if event.startswith("socket."):
            raise PermissionError("NO_NETWORK_IN_SOURCE_REPLAY")
        if event == "subprocess.Popen":
            require(args[1] == ["pdftotext", "-layout", str(SEALED_Q1), "-"], "ONLY_LOCAL_SEALED_PDF_READ")
        if event == "open" and not isinstance(args[0], int) and (args[2] or 0) & (
                os.O_RDWR | os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            require(Path(os.fsdecode(args[0])).resolve() in {output, Path(os.devnull)}, "ONLY_PRIVATE_RECEIPT_WRITE")

    sys.addaudithook(guard)
    identity = authority()
    market = sources_and_opens()
    result = {"status": "EXACT_PREDECESSOR_OPEN_UNPROVEN_RELATED_UNIT_POSITIVE_BUT_WRONG_ISSUE",
              "frozen_month": "202105", "stable_security_id": COMMON, "required_open": ENTRY, "end": EXIT,
              "historical_identity": identity, "original_quote_provenance": market, "original_04": official_replay(),
              "next_necessary_evidence": "Nasdaq normal official open of G9440B107 for 2021-06-01 with exchange time, price, size, condition and authorized historic receipt, or an authoritative no-open event plus approval of the original no-fill cash treatment.",
              "official_changes": 0, "network_calls": 0, "shared_writes": 0}
    with output.open("x") as stream:
        json.dump(result, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write("\n")
    print(json.dumps(pin(output), ensure_ascii=False))
