"""One CATM slot. Reopen the licensed original, canonical 03 ledger and original 04 comparator."""

from argparse import ArgumentParser
from copy import deepcopy
import csv
from decimal import Decimal as D, ROUND_DOWN
from hashlib import file_digest
import io
import json
import os
from pathlib import Path
import subprocess
import sys
from xml.etree import ElementTree
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
SELECTION = HERE.parent
LANES = SELECTION.parent
PROJECT = LANES.parents[2]
MAP = LANES.parent
DATA = PROJECT / "因子研究与量化选股/研究数据"
FREE = DATA / "纳斯达克免费数据获取_2026-11-30"
SHARADAR = DATA / "Sharadar研究适用性审查_2026-12-01"
NATIVE03 = PROJECT / "03_风控与交易执行/V1.2自有模拟"
PORTAL = LANES / "portal"
SOURCE = SELECTION / "increment_and_cost_next_candidate/moderator_readback_0542"
CASH_ESTIMATE = MAP / "V1.2中控联调/same_pool_cash_mergers.json"
RELATED_INDEX = DATA / "历史资格研究批次与归档边界_2026-11-30/derived"
SID, TICKER, MONTH = "SHARADAR:195247", "CATM", "202105"
ENTRY, EXIT = "2021-06-01T13:30:00+00:00", "2021-07-01T13:30:00+00:00"
DECISION = "2021-05-28T20:00:01+00:00"
ACCESSION = "0001354457-21-000686"
ISSUER_ACCESSION = "0001104659-21-083463"
KIND = "eligible_universe_equal_weight"

sys.path[:0] = [str(NATIVE03), str(PORTAL), str(SELECTION / "wave21"), str(SELECTION / "wave20")]
import historical_merger_receivable as native_merger
import historical_merger_registry as registry
import historical_portfolio as native_book
from performance import benchmark_result, build_report, document, instant, timestamp
import same_pool as pool


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as stream:
        return {"path": str(path), "bytes": path.stat().st_size, "sha256": file_digest(stream, "sha256").hexdigest()}


def save(path, body):
    with path.open("x") as stream:
        json.dump(body, stream, ensure_ascii=False, allow_nan=False, indent=2)
        stream.write("\n")
    return pin(path)


def open_vendor_rows(table, source, predicate):
    path = Path(source["path"])
    require(pin(path) == {k: source[k] for k in ("path", "bytes", "sha256")}
            and source["table"] == table and source["status"] == "DOWNLOADED", "SHARADAR_EXACT_DOWNLOADER_RECEIPT")
    with ZipFile(path) as z, io.TextIOWrapper(z.open(z.namelist()[0]), encoding="utf-8") as stream:
        return [item for item in csv.DictReader(stream) if predicate(item)]


def licensed_evidence():
    manifests = (FREE / "form25_manifest.jsonl", FREE / "snapshots/final_20261130T115334Z/form25_manifest.jsonl")
    hits = [[json.loads(line) for line in path.read_bytes().splitlines() if ACCESSION.encode() in line]
            for path in manifests]
    require(hits[0] == hits[1] and [row["status"] for row in hits[0]] == ["failed", "downloaded"],
            "FORM25_CANONICAL_AND_SEALED_RECEIPT_DRIFT")
    source = hits[0][-1]
    path = Path(source["path"])
    require(pin(path) == {k: source[k] for k in ("path", "bytes", "sha256")}
            and source["license_status"] == "SEC_public_information_with_attribution", "FORM25_RAW_OR_LICENCE_DRIFT")
    xml = ElementTree.fromstring(path.read_bytes())
    fields = {key: xml.findtext(key) for key in ("exchange/entityName", "issuer/cik", "issuer/entityName",
              "issuer/fileNumber", "descriptionClassSecurity", "ruleProvision", "signatureData/signatureDate")}
    require(fields == {k: source["fields"][k] for k in fields} and fields["issuer/cik"] == "0001671013"
            and fields["descriptionClassSecurity"] == "Common Stock"
            and source["effective_delisting_date"] is source["terminal_cashflow"] is None
            and xml.find("terminal_cashflow") is None, "FORM25_SECURITY_OR_CASH_SCOPE_DRIFT")
    catalog_path = SHARADAR / "derived/source_receipts_snapshot.json"
    named = {row["table"]: row for row in read(catalog_path)["sources"] if row["table"] in {"tickers", "actions", "stocks"}}
    tickers = open_vendor_rows("tickers", named["tickers"], lambda r: (r["permaticker"], r["table"]) == ("195247", "stocks"))
    require(len(tickers) == 1 and tickers[0]["ticker"] == TICKER and "CIK=0001671013" in tickers[0]["secfilings"]
            and tickers[0]["cusips"].split() == ["G1991C105", "14161H108"], "EXACT_PERMANENT_ID_OR_ISSUE_HISTORY_DRIFT")
    acts = open_vendor_rows("actions", named["actions"], lambda r: r["ticker"] == TICKER and ENTRY[:10] <= r["date"] <= EXIT[:10])
    cash = [row for row in acts if row["action"] == "acquisitioncash"]
    require(len(cash) == 1 and D(cash[0]["value"]) == D("39") and cash[0]["date"] == "2021-06-18"
            and {r["action"] for r in acts} == {"acquisitioncash", "acquisitionby", "delisted"},
            "RAW_VENDOR_ACTION_ROLE_OR_TIME_DRIFT")
    delivery_path = FREE / "final_delivery_receipt.json"
    delivery = read(delivery_path)["delivery_at_utc"]
    require(instant(source["acceptance_at_utc"]) < instant(EXIT) < instant(source["attempted_at_utc"])
            <= instant(source["downloaded_at_utc"]) < instant(delivery)
            and all(instant(row["completed_at"]) > instant(EXIT) for row in named.values()), "FORM25_OR_VENDOR_TIME_CHAIN")
    matching_catalog_refs = []
    catalogues = [FREE / "manifest.json", FREE / "bootstrap_manifest.jsonl", RELATED_INDEX / "source_registry.json",
                 RELATED_INDEX / "archive_unique_objects.csv", RELATED_INDEX / "archive_path_aliases.csv"]
    needles = (ISSUER_ACCESSION, "000110465921083463", "tm2119314d2_8k")
    for path in catalogues:
        raw = path.read_bytes().lower()
        if any(s.lower().encode() in raw for s in needles):
            matching_catalog_refs.append(pin(path))
    model_ref = next(row for row in read(CASH_ESTIMATE)["overlays"] if (row["period"], row["security_id"]) == (MONTH, SID))
    require(model_ref["disclosed_cash_per_share_usd"] == "39.00" and model_ref["legal_effective_date"] == "2021-06-21"
            and model_ref["payment_or_broker_cash_available_at"] is None, "EARLIER_RESEARCH_ESTIMATE_DRIFT")
    return {"original_sec_form25": source, "original_sec_fields": fields,
            "receipt_manifests": [pin(path) for path in manifests], "earlier_failed_downloads": len(hits[0]) - 1,
            "sealed_delivery": {"ref": pin(delivery_path), "at": delivery},
            "issuer_8k": {"accession": ISSUER_ACCESSION, "prior_estimate_ref": pin(CASH_ESTIMATE),
                         "actual_matching_archive_catalogue_refs": matching_catalog_refs,
                         "issuer_primary_original_reopened": False, "historical_project_received_at": None},
            "licensed_ticker": tickers[0], "licensed_actions": acts, "vendor_download_catalog": pin(catalog_path),
            "vendor_download_receipts": named, "conditional_value_per_share": str(D(cash[0]["value"])),
            "public_first_published_at": None, "effective_cusip_at_horizon_confirmed": None,
            "actual_cash_posted_at": None, "actual_cash_available_at": None,
            "binding": "Form 25 proves issuer, venue and class. Vendor action supplies the retrospective amount."}


def frozen_seat():
    _, label_refs, refs, _, _ = pool.load_inputs()
    schedule = pool.schedule([{"score_months": [MONTH]}], refs)
    time = schedule[MONTH]
    require([v.isoformat() for v in time[1:]] == [DECISION, ENTRY, EXIT], "ORIGINAL_202105_CLOCK_DRIFT")
    census_path = SOURCE / "MOTHER_POOL_UNKNOWN.json"
    census = read(census_path)[MONTH]
    state = census["unknown"][SID]
    denominator = census["census"]["frozen_mother_n"]
    require(denominator == 2913 and len(census["unknown"]) == 62 and state == {
            "entry": "MODELED_ENTRY_PASSES", "exit": "FROZEN_ACTION_UNRESOLVED", "label": "action_unresolved"},
            "ORIGINAL_FROZEN_UNDECIDED_SEAT_DRIFT")
    columns = ["score_month", "security_id", "permaticker", "ticker_canonical", "eligibility_asof_utc", "life_start_date",
               "last_trade_exit_date", "exchange_reconstructed", "venue_date_precision", "category_snapshot", "eligibility_reason"]
    members = pool.group_table(refs["eligibility"], [("score_month", "==", 202105), ("eligible", "==", True),
                              ("permaticker", "==", 195247)], columns)
    require(len(members) == 1 and members[0]["security_id"] == SID and members[0]["ticker_canonical"] == TICKER
            and members[0]["exchange_reconstructed"] == "NASDAQ"
            and pool.clock(members[0]["eligibility_asof_utc"]) <= time[1], "EXACT_ORIGINAL_MEMBERSHIP_DRIFT")
    member = members[0]
    with pool.check_ref(label_refs[MONTH]).open(newline="") as stream:
        rows = [row for row in csv.DictReader(stream) if row["security_id"] == SID and row["horizon_id"] == "1m"]
    require(len(rows) == 1 and rows[0]["label_status"] == "action_unresolved" and not rows[0]["forward_return"]
            and pool.clock(rows[0]["expected_exit_at"]) == time[3], "ORIGINAL_1M_LABEL_DRIFT")
    label = rows[0]
    quotes = pool.read_quotes(schedule, {MONTH: {SID: member}}, refs["quotes"])
    entry = quotes[(195247, time[2].date())]
    exit_row = quotes.get((195247, time[3].date()))
    entry_status, quantity = pool.opening_outcome(member, entry, time[2], pool.CAPITAL / denominator)
    exit_status, unused_income = pool.value_status(label, entry, exit_row)
    require(entry_status == state["entry"] and exit_status == state["exit"] and unused_income is None
            and str(entry["open"]) == "38.94" and exit_row is None, "EXACT_FROZEN_QUOTE_MODEL_DRIFT")
    seat = pool.flatten(MONTH, time, range(denominator),
                        (SID, member, label, entry, exit_row, entry_status, exit_status, quantity, None, "UNKNOWN_SLOT"))
    return seat, {"frozen_census": pin(census_path), "frozen_label": label_refs[MONTH], "frozen_eligibility": refs["eligibility"],
                  "frozen_prices": refs["quotes"], "licensed_scope": refs["source_rights"], "label": label,
                  "exact_observed_open": entry | {"date": entry["date"].isoformat()}, "same_security_exit_open": exit_row}


def packet_for(seat, refs, evidence, *, clock, cusip):
    prior = next(row for row in read(CASH_ESTIMATE)["overlays"] if row["security_id"] == SID and row["period"] == MONTH)
    proof = {"security_id": SID, "ticker": TICKER, "old_cusip": cusip,
             "route": "automatic_cash_only_ordinary_non_appraisal", "successor_security_id": None,
             "broker_cash_available_at": None, "event_shares_per_normalized_unit": "1",
             "completion_evidence_available_by": clock, "legal_effective_date": prior["legal_effective_date"],
             "usd_per_share": evidence["conditional_value_per_share"],
             "entry_evidence_sha256": native_book.hash_body([refs["frozen_prices"], refs["exact_observed_open"]]),
             "audit_context": {"basis": "unauthorised proposed cash-right hypothesis for original validator",
                               "actual_cusip_at_event_confirmed": False,
                               "archived_form25": evidence["original_sec_form25"]["sha256"]}}
    config = {"scope": native_book.SCOPE, "currency": "USD", "matching": "modeled_complete_fill_at_observed_open",
              "fee_bps": 10, "price_basis": "vendor_split_normalized", "max_positions": 1,
              "model_basis": native_book.MERGER_MODEL, "starting_cash": seat["starting_slot_usd"],
              "seat_sha256": native_book.hash_body(seat), "evidence_sha256": native_book.hash_body(proof)}
    return {"config": config, "seat": seat, "evidence": proof}


def refused(call, message):
    try:
        call()
    except ValueError as error:
        require(str(error) == message, "UNEXPECTED_NATIVE_REFUSAL:" + str(error))
        return str(error)
    raise ValueError("NATIVE_ENTRY_WRONGLY_ADMITTED:" + message)


def custody_and_bounds(output, seat, refs, evidence):
    clocks = evidence["vendor_download_receipts"]
    actual_joint_source_clock = max([evidence["original_sec_form25"]["downloaded_at_utc"],
                                    *(v["completed_at"] for v in clocks.values())], key=instant)
    require(instant(actual_joint_source_clock) > instant(seat["exit_at"]), "CATM_ACTUAL_SOURCE_TIME_SHOULD_BE_LATE")
    # One source-listed CUSIP is used to reach the native time guard. This does not confirm its effective use.
    test_cusip = evidence["licensed_ticker"]["cusips"].split()[0]
    private_packet = packet_for(seat, refs, evidence, clock=actual_joint_source_clock, cusip=test_cusip)
    packet_file = output / "CATM_UNREGISTERED_LATE_INPUT_PROBE.json"
    sample = save(packet_file, private_packet)
    late = refused(lambda: native_merger.merger_events(private_packet), "CASH_MERGER_CLOCK_FAILURE")
    accounts = read(registry.REGISTRY)
    require(all(row["seat"] != [MONTH, SID] for row in accounts.values()), "ORIGINAL_REGISTRY_ALREADY_APPROVES_TARGET_SEAT")
    stub = output / "MUST_NOT_CREATE.sqlite3"
    argv = [sys.executable, "-B", str(NATIVE03 / "historical_merger_cli.py"), "replay", "--packet",
            str(packet_file), "--db", str(stub)]
    proc = subprocess.run(argv, capture_output=True, text=True, check=False, timeout=20)
    require(proc.returncode == 2 and not proc.stdout and proc.stderr.strip() == "CASH_MERGER_PACKET_NOT_REGISTERED"
            and not stub.exists(), "ORIGINAL_CASH_MERGER_CLI_MUST_FAIL_WITHOUT_CREATING_ACCOUNT")
    budget, units = (D(seat[k]) for k in ("starting_slot_usd", "modeled_quantity"))
    opened, confirmed_cash, residual = (D(value) for value in (seat["entry_open"], evidence["conditional_value_per_share"],
                                                               seat["residual_cash_after_buy"]))
    cost = D(seat["buy_fee"])
    proportional_reference = confirmed_cash / opened - 1
    collected = units * confirmed_cash
    paid, uncollected = residual + collected, residual
    # The later-received dealing terms are deliberately replaced with an early public clock only in this diagnostic.
    # It tests shape, not authority: Form 25 has no cash or effective issue identifier.
    public_clock = evidence["original_sec_form25"]["acceptance_at_utc"]
    public_only = packet_for(seat, refs, evidence, clock=public_clock, cusip=test_cusip)
    maximum = (budget / opened).quantize(pool.UNIT, rounding=ROUND_DOWN)
    require(units == maximum and units * opened <= budget < (units + pool.UNIT) * opened
            and pool.cents(units * opened) == D(seat["buy_notional"]), "INDEPENDENT_SIX_DIGIT_QUANTITY_CHECK")
    events = native_merger.merger_events(public_only)
    require([row["kind"] for row in events] == ["initial_cash", "rebalance", "cash_merger_receivable", "receivable_valuation"]
            and D(events[-1]["cash"]) == residual and D(events[-1]["cash_receivables_total"]) == collected
            and D(events[-1]["nav_exact"]) == paid and events[-1]["positions"] == {}
            and events[-2]["merger_posting"]["cash_credit"] == "0"
            and events[-2]["merger_posting"]["actual_payment_at"] is None, "PRIVATE_ORIGINAL_RECEIVABLE_NOT_EQUAL_TO_HAND_CALC")
    research_only = save(output / "PRIVATE_ORIGINAL_03_RECEIVABLE_ARITHMETIC.json",
                         {"status": "PRIVATE_PUBLIC_CLOCK_HYPOTHESIS_ONLY_NO_REGISTRATION", "events": events})
    return {"actual_03_registry_refusal": {"argv": argv, "exit": proc.returncode, "stderr": proc.stderr.strip(),
                                           "sqlite_created": stub.exists(), "registration_file": pin(registry.REGISTRY),
                                           "packet": sample, "original_registry_seat_present": False},
            "original_pure_03_gate": {"code": pin(Path(native_merger.__file__)), "true_archive_clock": actual_joint_source_clock,
                                      "late_evidence_refusal": late,
                                      "early_public_only_hypothesis_clock": public_clock,
                                      "early_public_only_hypothesis_result": research_only,
                                      "early_probe_confirms_neither_cash_terms_nor_issue_id": True,
                                      "same_frozen_slot_exact_unrounded_notional_usd": str(units * opened),
                                      "strictly_affordable_whole_micro_units_diagnostic": str(maximum),
                                      "position_size_aligned": True},
            "conditional_research": {"slot_budget_usd": str(budget), "modeled_units": str(units),
              "hypothetical_cash_right_if_fully_recognized_usd": str(collected), "residual_cash_usd": str(residual),
              "unasserted_actual_accounts_or_collections": True, "unrounded_price_only_gross_return": str(proportional_reference),
              "range_scope": "range of this specified cash entitlement from zero recognition to full contractual par, no other cash flows",
              "zero_recognition_terminal_value_usd": str(uncollected), "par_recognition_terminal_value_usd": str(paid),
              "zero_recognition_return": str(uncollected / budget - 1), "par_recognition_return": str(paid / budget - 1),
              "zero_recognition_benchmark_input_gross": str((uncollected + cost) / budget - 1),
              "par_recognition_benchmark_input_gross": str((paid + cost) / budget - 1),
              "zero_recognition_contribution_bp": str((uncollected / budget - 1) * D(10000) / 2913),
              "par_recognition_contribution_bp": str((paid / budget - 1) * D(10000) / 2913),
              "actual_broker_cash_credit": None}}


def original_04(output, modeled):
    path = SOURCE / "original_202105_benchmark_input.json"
    benchmark = read(path)
    originals = benchmark[KIND]["periods"][0]["member_gross_returns"]
    unknown = sorted(sid for sid, value in originals.items() if value is None)
    require(len(originals) == 2913 and len(unknown) == 62 and SID in unknown and originals[SID] is None,
            "FROZEN_MOTHER_PACKET_EXACT_62_REQUIRED")
    before = {"benchmark_packet": pin(path)}
    cases = {"formal": benchmark}
    for name, key in (("isolated_zero_recognition", "zero_recognition_benchmark_input_gross"),
                      ("isolated_par_recognition", "par_recognition_benchmark_input_gross")):
        data = deepcopy(benchmark)
        pool_packet = data[KIND]
        period = pool_packet["periods"][0]
        period["member_gross_returns"][SID] = modeled["conditional_research"][key]
        evidence = modeled["original_pure_03_gate"]["true_archive_clock"]
        period["available_at"] = max(period["available_at"], evidence, key=instant)
        pool_packet["source"] = "Private CATM evidence bounds, complete frozen membership and only this seat tested"
        pool_packet["benchmark_id"] = "isolated_CATM_cash_recognition_explicitly_unapproved"
        pool_packet["version"] = document([pool_packet["version"], name, period["available_at"]])[1]
        cases[name] = data
    report = {}
    for strategy in ("Mom12m", "AssetGrowth"):
        sub = SOURCE / ("original_202105_" + strategy)
        ledger_file, orig_file, db, packet_file = [sub / name for name in
            ("04_input.json", "04_report.json", "ledger_10.sqlite3", "03_packet_10.json")]
        books = {item.name: pin(item) for item in (ledger_file, orig_file, db, packet_file)}
        ledger, original = read(ledger_file), read(orig_file)
        boat = native_book.load_book(db, native_book.hash_body(read(packet_file)))
        events = boat["events"]
        require(ledger["source_ledger_id"] == events[-1]["ledger_id"]
                and ledger["source_ledger_sha256"] == document(boat)[1]
                and all(SID not in row["positions"] and all(action["security_id"] != SID for action in row.get("fills", []))
                        for row in events), "ORIGINAL_03_LEDGER_CHAIN_DRIFT_OR_CATM_IN_STRATEGY")
        controls = {}
        for name, data in cases.items():
            current = build_report(ledger, data)
            comparison = benchmark_result(KIND, data[KIND], ledger, current["valuations"])
            expect = unknown if name == "formal" else [sid for sid in unknown if sid != SID]
            require(current["benchmarks"][KIND] == comparison and comparison["status"] == "limited"
                    and comparison["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING" and comparison["missing_members"] == expect
                    and "cumulative_net_return_pct" not in comparison
                    and current["benchmarks"]["market"] == original["benchmarks"]["market"]
                    and current["source_ledger_id"] == original["source_ledger_id"]
                    and current["net_return_pct"] == original["net_return_pct"]
                    and (name != "formal" or current == original), "ORIGINAL_04_REPLAY_OR_RESEARCH_ISOLATION_DRIFT")
            controls[name] = {"report": save(output / (strategy + "_" + name + ".json"), current),
                              "status": comparison["status"], "reason": comparison["reason"], "missing_count": len(expect),
                              "same_missing_permanent_ids": True, "CATM_is_formally_missing": name == "formal"}
        require(books == {item.name: pin(item) for item in (ledger_file, orig_file, db, packet_file)}, "ORIGINAL_BOOKS_CHANGED")
        report[strategy] = {"inputs": books, "terminal_receipt": events[-1]["ledger_id"], "terminal_event_upper_seq": events[-1]["event_upper_seq"],
                            "actual_03_CATM_target_or_fills": 0, "actual_03_CATM_account_credit": None,
                            "same_original_strategy_net_return": original["net_return_pct"], "comparisons": controls}
    require(before["benchmark_packet"] == pin(path), "ORIGINAL_MOTHER_PACKET_CHANGED")
    return before | {"entry": pin(PORTAL / "performance.py"), "strategies": report, "formal_missing": 62,
                     "isolated_one_member_probe_remaining_unknown": 61, "formal_same_pool_return": None}


def main(output):
    evidence = licensed_evidence()
    seat, refs = frozen_seat()
    modeled = custody_and_bounds(output, seat, refs, evidence)
    report = original_04(output, modeled)
    return {"status": "CATM_REAL_SOURCE_CUSTODY_READBACK_ORIGINAL_03_AND_04_FORMAL_REFUSALS_PRESERVED",
            "security_id": SID, "period": MONTH, "window": [ENTRY, EXIT], "seat": seat, "frozen_provenance": refs,
            "licensed_evidence": evidence, "original_03_and_research_bounds": modeled, "original_04": report,
            "exact_remaining_requirements": ["effective class/CUSIP and issuer or exchange-agent cash allocation bound to this seat",
                "approved historically available equivalence or actual at-horizon project receipt of the required source bodies",
                "approved 03 seat registration for the exact retained quantity and evidence",
                "broker/clearing record and actual cash time for any claim that the entitlement settled or became spendable"],
            "new_formal_labels": 0, "original_formal_unknown": 62, "network_calls": 0, "authority_writes": 0}


if __name__ == "__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    arg = ArgumentParser(description=__doc__)
    arg.add_argument("output", help="unused simple output directory name within the candidate")
    name = arg.parse_args().output
    require(name.startswith("run_") and "/" not in name and ".." not in name, "SIMPLE_PRIVATE_OUTPUT_REQUIRED")
    output = HERE / name
    require(output.resolve() == output, "EXACT_PRIVATE_OUTPUT_REQUIRED")
    output.mkdir()

    def audit(event, args):
        if event.startswith("socket."):
            raise PermissionError("NO_NETWORK_ON_THIS_REPLAY")
        if event != "open" or isinstance(args[0], int):
            return
        target = Path(os.fsdecode(args[0])).resolve()
        if (args[2] or 0) & (os.O_RDWR | os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            require(target.is_relative_to(output) or target == Path(os.devnull), "NO_WRITES_OUTSIDE_CANDIDATE:" + str(target))

    sys.addaudithook(audit)
    receipt = main(output)
    print(json.dumps(save(output / "RESULT.json", receipt), ensure_ascii=False))
