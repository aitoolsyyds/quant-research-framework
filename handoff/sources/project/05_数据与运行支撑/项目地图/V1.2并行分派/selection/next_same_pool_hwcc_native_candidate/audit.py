"""Native proof at the exact 202105 HWCC company-action boundary."""

from collections import Counter
from copy import deepcopy
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
from xml.etree import ElementTree
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
SELECTION = HERE.parent
LANES = SELECTION.parent
ROOT = LANES.parents[2]
DATA = ROOT / "因子研究与量化选股/研究数据"
FREE = DATA / "纳斯达克免费数据获取_2026-11-30"
RECEIPTS = DATA / "Sharadar研究适用性审查_2026-12-01/derived/source_receipts_snapshot.json"
CENSUS = SELECTION / "increment_and_cost_next_candidate/moderator_readback_0542"
NATIVE = ROOT / "03_风控与交易执行/V1.2自有模拟"
COMMON = "SHARADAR:194533"
MONTH = "202105"
BENCHMARK = "eligible_universe_equal_weight"
FILING = "0001171843-21-004354"
FORM25 = "0001354457-21-000960"
ENTRY = "2021-06-01T13:30:00+00:00"
EXIT = "2021-07-01T13:30:00+00:00"
sys.path[:0] = [str(SELECTION / name) for name in ("next_same_pool_authority_closure_candidate", "wave31")]
from probe import pin, read, require, refused, save, pool, native_book, native_merger, registry
from audit_spinoff import vendor_rows
from performance import build_report, document, instant


def evidence(unknown):
    action_ids = [sid.split(":")[1] for sid, row in unknown.items() if row["label"] == "action_unresolved"]
    symbols, master_ref = vendor_rows("tickers", ["ticker", "permaticker", "name", "cusips", "relatedtickers", "secfilings"],
                                      [("permaticker", "in", action_ids), ("table", "==", "stocks")])
    require(len(symbols) == len(action_ids), "EXACT_28_FROZEN_ACTION_IDENTITY_KEYS")
    master = next(row for row in symbols if row["permaticker"] == "194533")
    require(master["ticker"] == "HWCC" and master["cusips"] == "44244K109", "ORIGINAL_HWCC_IDENTITY_DRIFT")
    actions, action_ref = vendor_rows("actions", ["date", "action", "ticker", "value", "contraticker"],
                                     [("ticker", "in", [row["ticker"] for row in symbols]),
                                      ("date", ">=", ENTRY[:10]), ("date", "<=", EXIT[:10])])
    hwcc = [row for row in actions if row["ticker"] == "HWCC"]
    consideration, = [row for row in hwcc if row["action"] == "acquisitioncash"]
    require(consideration["date"] == "2021-06-15" and pool.D(consideration["value"]) == pool.D("5.30"),
            "ORIGINAL_CASH_ACTION_DRIFT")
    receipts = {row["table"]: row for row in read(RECEIPTS)["sources"] if row["table"] in ("tickers", "actions", "stocks")}
    for table, ref in (("tickers", master_ref), ("actions", action_ref)):
        normal = read(ROOT / ref["audit"])
        require(normal["source_sha256"] == receipts[table]["sha256"] and receipts[table]["status"] == "DOWNLOADED",
                "EXACT_LICENSED_NORMALIZATION_CHAIN")

    archive = FREE / "raw/submissions.zip"
    archive_meta = archive.with_suffix(".zip.meta.json")
    meta = read(archive_meta)
    require(meta["status"] == "downloaded" and archive.stat().st_size == meta["bytes"], "SEC_ARCHIVE_METADATA_DRIFT")
    filings = {}
    identities = {"HWCC": "0001356949", "WIFI": "0001169988", "STAY": "0001581164", "WTRE1": "0001601669"}
    with ZipFile(archive) as zipped:
        for ticker, cik in identities.items():
            name = f"CIK{cik}.json"
            recent = json.loads(zipped.read(name))["filings"]["recent"]
            rows = [{key: recent[key][i] for key in ("accessionNumber", "acceptanceDateTime", "form", "items",
                                                     "reportDate", "primaryDocument")}
                    for i, stamp in enumerate(recent["acceptanceDateTime"])
                    if "2021-05-28" <= stamp[:10] <= "2021-07-02" and
                    ((recent["form"][i] == "8-K" and "2.01" in recent["items"][i].split(","))
                     or recent["form"][i] == "25-NSE")]
            filings[ticker] = {"cik": cik, "zip_member": name, "member_crc32": f"{zipped.getinfo(name).CRC:08x}",
                               "edgar_entries": rows}
    primary, = [row for row in filings["HWCC"]["edgar_entries"] if row["accessionNumber"] == FILING]
    require(primary["acceptanceDateTime"] == "2021-06-15T20:40:17.000Z"
            and primary["reportDate"] == "2021-06-15" and instant(ENTRY) < instant(primary["acceptanceDateTime"]) < instant(EXIT),
            "EXACT_HISTORICAL_INDEX_CLOCK_DRIFT")
    form_manifest = FREE / "form25_manifest.jsonl"
    form, = [row for line in form_manifest.read_bytes().splitlines() if FORM25.encode() in line
             and (row := json.loads(line))["status"] == "downloaded"]
    form_path = Path(form["path"])
    require(pin(form_path)["sha256"] == form["sha256"] and instant(form["acceptance_at_utc"]) > instant(EXIT),
            "ORIGINAL_FORM25_OR_LATE_PUBLIC_FILE_CLOCK_DRIFT")
    xml = ElementTree.fromstring(form_path.read_bytes())
    require(xml.findtext("issuer/cik") == identities["HWCC"] and form["terminal_cashflow"] is None,
            "ORIGINAL_FORM25_SCOPE_OR_ISSUER_DRIFT")
    q1 = SELECTION / "wave35/sec_13f_2021q1.pdf"
    q1_text = subprocess.run(["pdftotext", "-layout", q1, "-"], check=True, capture_output=True, text=True, timeout=12).stdout
    classifications = {key: [line.strip() for line in q1_text.splitlines() if line.startswith(prefix)]
                       for key, prefix in {"HWCC": "44244K 10 9", "WIFI": "09739C 10 2", "STAY": "30224P 20 0"}.items()}
    require(len(classifications["HWCC"]) == 1 and classifications["HWCC"][0].endswith("COM")
            and "UNIT" in classifications["STAY"][0], "ARCHIVED_HISTORICAL_CLASS_LINK_DRIFT")
    boundary = DATA / "历史资格研究批次与归档边界_2026-11-30/derived"
    indexes = [FREE / name for name in ("manifest.json", "bootstrap_manifest.jsonl", "terminal_manifest.jsonl",
                                        "reference_manifest.jsonl", "identity_source_manifest.jsonl")]
    indexes += [boundary / name for name in ("source_registry.json", "archive_unique_objects.csv", "archive_path_aliases.csv")]
    needles = [FILING.encode(), FILING.replace("-", "").encode(), primary["primaryDocument"].lower().encode(),
               b"0001356949-21-000011", b"000135694921000011"]
    matches = {}
    for index in indexes:
        body = index.read_bytes().lower()
        matches[str(index)] = {"sha": pin(index)["sha256"], "matches": [s.decode() for s in needles if s in body]}
    return {
        "action_only_scope_ids": sorted(action_ids), "action_rows_by_security": dict(Counter(row["ticker"] for row in actions)),
        "security_master": master, "master_source": master_ref, "action_source": action_ref, "licensed_hwcc_actions": hwcc,
        "project_vendor_receipts": receipts, "sec_submissions_project_archive": meta,
        "sec_archive_receipt": pin(archive_meta), "sec_archive_checked_member_crc_only": True,
        "primary_clock": primary, "selected_sec_index_readback": filings, "form25": form,
        "q1_13f_reference": pin(q1), "q1_identity_types": classifications, "catalog_search": matches,
        "historical_project_receipt_for_8k_body": None, "account_allocation_or_payment_receipt": None,
        "latest_true_receipt_for_historical_input": max((meta["downloaded_at_utc"],
            *(row["completed_at"] for row in receipts.values())), key=instant),
    }


def frozen(unknown):
    _, labels, refs, _, _ = pool.load_inputs()
    schedule = pool.schedule([{"score_months": [MONTH]}], refs)
    member_all = pool.read_membership(schedule, refs)
    members = member_all[MONTH]
    time = schedule[MONTH]
    require(len(members) == 2913 and len(unknown) == 62
            and [value.isoformat() for value in time[2:]] == [ENTRY, EXIT], "FROZEN_SCOPE_OR_SCHEDULE_DRIFT")
    member = members[COMMON]
    label = pool.label_rows(MONTH, time, members, labels[MONTH])[COMMON]
    quote = pool.read_quotes(schedule, {MONTH: {COMMON: member}}, refs["quotes"])
    start = quote[194533, time[2].date()]
    end = quote.get((194533, time[3].date()))
    start_status, units = pool.opening_outcome(member, start, time[2], pool.CAPITAL / len(members))
    end_status, income = pool.value_status(label, start, end)
    require((start_status, end_status, income) == ("MODELED_ENTRY_PASSES", "FROZEN_ACTION_UNRESOLVED", None)
            and member["ticker_canonical"] == "HWCC" and pool.D(str(start["open"])) == pool.D("5.27") and end is None,
            "FROZEN_HWCC_OPEN_AND_ACTION_REQUIRED")
    return pool.flatten(MONTH, time, members,
                        (COMMON, member, label, start, end, start_status, end_status, units, income, "UNKNOWN_SLOT")), {
        "membership": refs["eligibility"], "label": labels[MONTH], "source_rights": refs["source_rights"],
        "frozen_quotes": refs["quotes"], "entry": start | {"date": start["date"].isoformat()}, "exit": end,
    }


def packet(seat, refs, src, clock):
    consideration, = [row for row in src["licensed_hwcc_actions"] if row["action"] == "acquisitioncash"]
    proof = {"security_id": COMMON, "ticker": "HWCC", "old_cusip": src["security_master"]["cusips"],
             "route": "automatic_cash_only_ordinary_non_appraisal", "successor_security_id": None,
             "broker_cash_available_at": None, "event_shares_per_normalized_unit": "1",
             "completion_evidence_available_by": clock, "legal_effective_date": consideration["date"],
             "usd_per_share": str(pool.D(consideration["value"]).quantize(pool.D("0.01"))),
             "entry_evidence_sha256": native_book.hash_body([refs["frozen_quotes"], refs["entry"]]),
             "audit_context": {"isolated_never_register": True, "vendor_consideration_retroactively_received": True,
                               "sec_8k_index_is_not_body_or_project_receipt": FILING}}
    config = {"scope": native_book.SCOPE, "currency": "USD", "matching": "modeled_complete_fill_at_observed_open",
              "fee_bps": 10, "price_basis": "vendor_split_normalized", "max_positions": 1,
              "model_basis": native_book.MERGER_MODEL, "starting_cash": seat["starting_slot_usd"],
              "seat_sha256": native_book.hash_body(seat), "evidence_sha256": native_book.hash_body(proof)}
    return {"config": config, "seat": seat, "evidence": proof}


def run(output):
    census = CENSUS / "MOTHER_POOL_UNKNOWN.json"
    unknown = read(census)[MONTH]["unknown"]
    src = evidence(unknown)
    seat, refs = frozen(unknown)
    late_packet = packet(seat, refs, src, src["latest_true_receipt_for_historical_input"])
    path = output / "UNREGISTERED_LATE_PACKET.json"
    save(path, late_packet)
    pure_rejection = refused(lambda: native_merger.merger_events(late_packet), "CASH_MERGER_CLOCK_FAILURE")
    db = output / "MUST_NOT_CREATE.sqlite3"
    argv = [sys.executable, "-B", str(NATIVE / "historical_merger_cli.py"), "replay", "--packet", str(path), "--db", str(db)]
    proc = subprocess.run(argv, capture_output=True, check=False, text=True, timeout=20)
    require(proc.returncode == 2 and not proc.stdout and proc.stderr.strip() == "CASH_MERGER_PACKET_NOT_REGISTERED"
            and not db.exists() and all(row["seat"] != [MONTH, COMMON] for row in read(registry.REGISTRY).values()),
            "ORIGINAL_NATIVE_03_REFUSAL_OR_REGISTRY_SCOPE_DRIFT")

    hypothetical = packet(seat, refs, src, src["primary_clock"]["acceptanceDateTime"])
    events = native_merger.merger_events(hypothetical)
    require([row["kind"] for row in events] == ["initial_cash", "rebalance", "cash_merger_receivable", "receivable_valuation"]
            and events[-2]["merger_posting"]["cash_credit"] == "0" and events[-2]["merger_posting"]["actual_payment_at"] is None,
            "ISOLATED_03_ENTITLEMENT_MUST_NOT_CREDIT_CASH")
    example = save(output / "PRIVATE_03_INDEX_CLOCK_ONLY.json", {"packet": hypothetical, "events": events})
    budget = pool.D(seat["starting_slot_usd"])
    gross = (pool.D(events[-1]["nav_exact"]) + pool.D(seat["buy_fee"])) / budget - 1
    benchmark_path = CENSUS / "original_202105_benchmark_input.json"
    original = read(benchmark_path)
    modified = deepcopy(original)
    period = modified[BENCHMARK]["periods"][0]
    require({sid for sid, value in period["member_gross_returns"].items() if value is None} == set(unknown)
            and len(period["member_gross_returns"]) == 2913, "ORIGINAL_PARENT_RETURN_GRID_DRIFT")
    period["member_gross_returns"][COMMON] = str(gross)
    period["available_at"] = max(period["available_at"], src["latest_true_receipt_for_historical_input"], key=instant)
    modified[BENCHMARK].update(source="Isolated index-clock cash entitlement hypothesis", benchmark_id="private_hwcc_index_clock",
                               version=document([modified[BENCHMARK]["version"], str(gross), period["available_at"]])[1])
    reports = {}
    for name in ("Mom12m", "AssetGrowth"):
        directory = CENSUS / f"original_202105_{name}"
        ledger_path, report_path, db_path, packet_path = [directory / key for key in
            ("04_input.json", "04_report.json", "ledger_10.sqlite3", "03_packet_10.json")]
        before = {source.name: pin(source) for source in (ledger_path, report_path, db_path, packet_path)}
        ledger = read(ledger_path)
        book = native_book.load_book(db_path, native_book.hash_body(read(packet_path)))
        require(ledger["source_ledger_id"] == book["events"][-1]["ledger_id"]
                and ledger["source_ledger_sha256"] == document(book)[1]
                and all(COMMON not in row["positions"] and all(fill["security_id"] != COMMON for fill in row.get("fills", []))
                        for row in book["events"]), "ORIGINAL_03_BOOK_NOT_IDENTICAL_OR_CONTAINS_THE_SEAT")
        formal, private = build_report(ledger, original), build_report(ledger, modified)
        require(formal == read(report_path) and formal["net_return_pct"] == private["net_return_pct"], "04_FORMAL_REPLAY_DRIFT")
        checks = {}
        for key, report, missing in (("formal", formal, set(unknown)), ("isolated", private, set(unknown) - {COMMON})):
            comp = report["benchmarks"][BENCHMARK]
            require(comp["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING" and set(comp["missing_members"]) == missing
                    and "cumulative_net_return_pct" not in comp, "ORIGINAL_04_MISSING_CENSUS_DRIFT")
            checks[key] = {"missing": len(missing), "reason": comp["reason"],
                           "report": save(output / f"{name}_{key}_04.json", report)}
        require(before == {source.name: pin(source) for source in (ledger_path, report_path, db_path, packet_path)},
                "ORIGINAL_INPUT_OR_BOOK_MUTATION")
        reports[name] = {"sources": before, "original_source_ledger_id": ledger["source_ledger_id"], "comparisons": checks}
    return {
        "status": "EXACT_HWCC_PUBLIC_INDEX_CLOCK_VERIFIED_STRICT_03_AND_04_STILL_REFUSED",
        "observed_at_utc": datetime.now(timezone.utc).isoformat(), "original_census": pin(census),
        "original_benchmark": pin(benchmark_path), "frozen_02_seat": seat, "input_sources": refs, "evidence": src,
        "native_03": {"argv": argv, "exit": proc.returncode, "stderr": proc.stderr.strip(), "db_created": db.exists(),
                      "registry": pin(registry.REGISTRY), "pure_actual_clock_rejection": pure_rejection,
                      "isolated_index_clock_proof": example, "isolated_receivable_usd": events[-1]["cash_receivables_total"],
                      "isolated_terminal_nav_usd": events[-1]["nav_exact"], "isolated_benchmark_gross_input": str(gross)},
        "native_04": reports,
        "formal_closed": 0, "formal_remaining": len(unknown),
        "remaining_fields": ["exact issuer 8-K/exchange agent body with binding SHA and completion/eligible issue terms",
                             "actual historical project receipt or explicitly authorized historical equivalence",
                             "native registered run ID with matched seat, evidence and config digests",
                             "for settled cash only: specific account or approved allocation/payment receipt and availability time"],
    }


if __name__ == "__main__":
    name, = sys.argv[1:]
    require(name.startswith("run_") and Path(name).name == name, "FRESH_PRIVATE_RUN_NAME")
    output = HERE / name
    output.mkdir()
    result = save(output / "RESULT.json", run(output))
    print(json.dumps(result, ensure_ascii=False))
