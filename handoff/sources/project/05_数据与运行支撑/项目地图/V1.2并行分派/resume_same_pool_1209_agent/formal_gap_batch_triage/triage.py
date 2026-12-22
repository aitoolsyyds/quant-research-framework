"""Align the frozen Window 44 missing seats with the accepted isolated overlay."""
from collections import Counter, defaultdict
from datetime import datetime, timezone
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from xml.etree import ElementTree
from zipfile import ZipFile


HERE = Path(__file__).resolve().parent
MODERATOR = HERE.parent / "next_missing_action/run-moderator-001/RESULT.json"
MODERATOR_SHA = "c0c9fc7f400b68b257aeb39cab50d254231917c3f44460e639ebb929578ecdf0"
spec = spec_from_file_location("_triage_window44_sources", HERE.parent / "verify.py")
existing = module_from_spec(spec)
spec.loader.exec_module(existing)
prior, pool = existing.prior, existing.pool

ENDPOINT_MISSING = "NO_FROZEN_EXACT_OPEN_ROW"
ENDPOINT_VOLUME = "NONPOSITIVE_FROZEN_DAILY_VOLUME"
ENDPOINT_OK = "POSITIVE_FROZEN_DAILY_OPEN"
CASH = {"acquisitioncash", "dividend", "specialdividend"}
NONCASH = {"acquisitionstock", "split", "spinoff", "spinoffdividend", "stockdividend"}
TERMINAL = {"bankruptcyliquidation", "regulatorydelisting", "voluntarydelisting"}
ELECTION = {"acquisitionelectcash", "acquisitionelectstock"}
IDENTITY = {"namechangefrom", "namechangeto", "tickerchangefrom", "tickerchangeto", "exchangefrom", "exchangeto"}

# Ordered by whether one precise independent artifact can narrow the original gap, before reading new returns.
PRIORITY = (
    ("202109", "SHARADAR:193982", "0001401680", "0001193125-21-300082", ("0001354457-21-001163",),
     "完成 8-K Item 2.01 和 Nasdaq ECA2021-220，绑定普通股 CUSIP 21925Y103、每股现金、法律生效日和例外。供应商金额由同一申报主体重复印证，仍需独立原文。"),
    ("202110", "SHARADAR:195230", "0001280600", "0001104659-21-142257", ("0001354457-21-001364",),
     "完成 8-K Item 2.01 和原要约/并购通告，明确未投要约普通股仍获得对价及例外、要约截止与法定合并的分别时点。"),
    ("202110", "SHARADAR:196874", "0001036188", "0001104659-21-134768", ("0001354457-21-001295", "0001354457-21-001296"),
     "SEC 13E-3/A 0001104659-21-134767 及 Nasdaq ECA2021-242 的 B 类专属 CUSIP、金额与生效时点。A 类与不分 A/B 的 Com 申报不得作 B 类定价依据。"),
    ("202108", "SHARADAR:197776", "0000887919", "0000887919-21-000045", ("0001354457-21-001058",),
     "SEC 并购切换条款绑定 PEBO 永久身份、比例及零碎股现金规则，另需经许可的生效前五完整有效交易日 VWAP 或结算代理实际每股现金基准。退出日 PEBO 开盘不能作零碎股现金价。"),
    ("202108", "SHARADAR:192600", "0001506439", "0001654954-21-009642", ("0001354457-21-001002",),
     "Delaware Certificate of Merger 的法律生效时间和原 Nasdaq 2021-09-01 13:30Z 开盘的证券与权益状态。已有 17.10 USD 对价双源，仍须证明该原模拟买入早于生效并获权。"),
)


def route(seat, actions):
    label = seat["frozen_label_status"]
    if label == "valid":
        assert ENDPOINT_VOLUME in {seat["entry_proof"], seat["exit_proof"]}
        return "positive_volume_or_trade_time_evidence_missing"
    if label == "missing_quote":
        assert ENDPOINT_MISSING in {seat["entry_proof"], seat["exit_proof"]}
        return "exact_entry_or_exit_quote_row_missing"
    assert label == "action_unresolved"
    codes = {row["action"] for row in actions}
    if codes & TERMINAL:
        return "terminal_delisting_or_liquidation_rights_unresolved"
    if codes & ELECTION:
        return "holder_election_and_allocation_unresolved"
    if codes & CASH and codes & NONCASH:
        return "cash_and_noncash_actions_require_wealth_bridge"
    if codes & NONCASH:
        return "noncash_corporate_action_requires_wealth_bridge"
    if codes & CASH:
        return "cash_corporate_action_requires_consideration_proof"
    if "spacmerger" in codes or codes & IDENTITY:
        return "security_class_identity_and_continuity_unresolved"
    return "corporate_action_without_classified_in_window_vendor_evidence"


def shortlist(seat_rows, archive, form25_manifest, source):
    by_key = {(row["month"], row["security_id"]): row for row in seat_rows}
    universe = [by_key[month, security] for month, security, *_ in PRIORITY]
    names = {row["ticker"] for row in universe}
    ids, identity_source = prior.vendor_rows(
        "tickers", ["ticker", "permaticker", "cusips", "secfilings", "currency", "exchange", "category"],
        [("table", "==", "stocks"), ("ticker", "in", sorted(names | {"PEBO"}))])
    by_ticker = {row["ticker"]: row for row in ids}
    assert len(ids) == len(by_ticker) == 6
    quotes, stock_source = prior.vendor_rows("stocks", ["ticker", "date", "open", "volume", "close", "closeunadj"],
        [("ticker", "in", sorted(names | {"PEBO"})), ("date", "in", ["2021-09-01", "2021-10-01", "2021-11-01", "2021-12-01"])])
    by_date = {(row["ticker"], row["date"]): row for row in quotes}
    assert len(quotes) == len(by_date)
    found = []
    for n, (month, security, cik, accession, forms25, needed) in enumerate(PRIORITY, start=1):
        row = by_key[month, security]
        assert row["formal_missing"] and row["isolated_missing"] and row["entry_proof"] == ENDPOINT_OK
        assert row["entry_model_status"] == "MODELED_ENTRY_PASSES"
        identity = by_ticker[row["ticker"]]
        assert security == "SHARADAR:" + identity["permaticker"] and identity["secfilings"].endswith("CIK=" + cik)
        quote = by_date[row["ticker"], row["entry_at_utc"][:10]]
        assert pool.D(quote["open"]) == pool.D(row["entry_open"]) and pool.D(quote["volume"]) == pool.D(row["entry_volume"]) > 0
        assert quote["close"] == quote["closeunadj"]
        filing = existing.archive_filing(archive, cik, accession)
        assert "2.01" in filing["items"].split(",")
        assert prior.instant(row["entry_at_utc"]) < prior.instant(filing["acceptanceDateTime"]) < prior.instant(row["exit_at_utc"])
        public_forms = []
        for accession25 in forms25:
            manifest_row, = [item for item in form25_manifest if item["accession"] == accession25 and item["status"] == "downloaded"]
            xml = existing.previous.handoff.FREE / f"raw/form25/{accession25}.xml"
            bound = prior.pin(xml)
            assert all(bound[key] == manifest_row[key] for key in ("sha256", "bytes", "path"))
            assert manifest_row["license_status"] == "SEC_public_information_with_attribution"
            tree = ElementTree.parse(xml)
            assert tree.findtext("issuer/cik") == cik and tree.findtext("exchange/cik") == "0001354457"
            public_forms.append({"accession": accession25, "class": tree.findtext("descriptionClassSecurity"),
                                 "artifact": bound, "project_received_at": manifest_row["downloaded_at_utc"]})
        other = {}
        if row["ticker"] == "PFBI":
            successor = by_date["PEBO", row["exit_at_utc"][:10]]
            assert by_ticker["PEBO"]["permaticker"] == "199082" and pool.D(successor["volume"]) > 0
            other = {"successor_identity": by_ticker["PEBO"], "successor_exit_open_not_cash_in_lieu": successor,
                     "modeled_successor_shares_if_ratio_confirmed": str(pool.D(row["quantity"]) * pool.D("0.58")),
                     "fractional_cash_unresolved": True}
        if row["ticker"] == "SHSP":
            other["public_terms_receipt"] = source["controller_public_evidence"]
        found.append({"priority": n, "original_slot": row, "identity": identity, "positive_vendor_entry_quote": quote,
                      "independent_8k_index": filing, "minimum_document_to_validate": needed, "form25_originals": public_forms,
                      "local_licensed_sources": [identity_source, stock_source, source["local_actions"], source["original_05_quotes"]]} | other)
    return found


def run():
    predecessor = prior.pin(MODERATOR)
    assert predecessor["sha256"] == MODERATOR_SHA
    latest = prior.read(MODERATOR)
    refused_before = pool.load_json(latest["local_only_refusal"])
    pool.check_ref(latest["local_first_original_04"])
    original_ref = pool.load_json(refused_before["predecessor"])["original_window"]
    original = pool.load_json(original_ref)
    pool.check_ref(original["license"])
    pool.check_ref(original["raw_05_quotes"])
    frozen_rows = pool.load_json(original["full_pool_refusal_and_seats"])
    formal = pool.load_json(original["exact_same_pool_benchmark_input"])
    isolated = pool.load_json(latest["isolated_benchmark"])

    unique_ids = {int(row["security_id"].split(":")[1]) for month in prior.SCOPE for row in frozen_rows[month]["unresolved"]
                  if row["frozen_label_status"] == "action_unresolved"}
    action_file = existing.previous.ACTIONS
    action_rows = pool.pq.read_table(action_file, filters=[("permaticker", "in", sorted(unique_ids)), ("date", ">=", "2021-09-01"),
                                                           ("date", "<=", "2021-12-01")], use_threads=False, pre_buffer=False).to_pylist()
    by_permanent = defaultdict(list)
    for row in action_rows:
        by_permanent[f"SHARADAR:{row['permaticker']}"].append(row)
    rows = []
    for i, month in enumerate(prior.SCOPE):
        left, right = formal["periods"][i], isolated["periods"][i]
        assert left["eligibility"] == right["eligibility"] and left["cost_fraction"] == right["cost_fraction"] is None
        assert len(left["eligibility"]["members"]) == original["eligible_pool"][month]
        assert set(left["member_gross_returns"]) == set(right["member_gross_returns"]) == set(left["eligibility"]["members"])
        left_missing, right_missing = ({k for k, v in p["member_gross_returns"].items() if v is None} for p in (left, right))
        original_unresolved = frozen_rows[month]["unresolved"]
        assert len(original_unresolved) == len({seat["security_id"] for seat in original_unresolved})
        assert right_missing <= left_missing == {seat["security_id"] for seat in original_unresolved}
        assert all(v is None or right["member_gross_returns"][k] == v for k, v in left["member_gross_returns"].items())
        for seat in original_unresolved:
            security = seat["security_id"]
            assert prior.instant(seat["entry_at"]) == prior.instant(left["start_at"])
            assert prior.instant(seat["exit_at"]) == prior.instant(left["end_at"])
            active = [r for r in by_permanent[security] if seat["entry_at"][:10] <= r["date"] <= seat["exit_at"][:10]]
            rows.append({"month": month, "security_id": security, "ticker": seat["membership_ticker"],
                         "entry_at_utc": seat["entry_at"], "exit_at_utc": seat["exit_at"], "entry_open": seat["entry_open"],
                         "entry_volume": seat["entry_daily_volume"], "entry_model_status": seat["entry_model_status"],
                         "entry_proof": seat["entry_proof"], "exit_proof": seat["exit_proof"], "quantity": seat["modeled_quantity"],
                         "original_label": seat["frozen_label_status"], "formal_missing": True, "isolated_missing": security in right_missing,
                         "isolated_return_if_evidenced": right["member_gross_returns"][security], "primary_route": route(seat, active),
                         "original_action_refs": [{k: r[k] for k in ("date", "action", "ticker", "contraticker", "value", "source_unit_mode",
                                                                      "known_additional_rights_exception")} for r in active]})

    iso_missing = [row for row in rows if row["isolated_missing"]]
    assert len(rows) == 195 and len(iso_missing) == 184
    assert len({(row["month"], row["security_id"]) for row in rows}) == 195
    route_totals = Counter(r["primary_route"] for r in rows)
    route_iso = Counter(r["primary_route"] for r in iso_missing)
    summary = {key: {"formal": route_totals[key], "isolated_remaining": route_iso[key],
                     "previously_resolved_in_isolation": route_totals[key] - route_iso[key]} for key in sorted(route_totals)}
    endpoint_counts = {}
    for bucket, selected in (("formal", rows), ("isolated_remaining", iso_missing)):
        endpoint_counts[bucket] = {"entries": dict(Counter(row["entry_proof"] for row in selected)),
                                   "exits": dict(Counter(row["exit_proof"] for row in selected)),
                                   "exact_endpoint_pattern": [{"entry": k[0], "exit": k[1], "seats": v} for k, v in sorted(
                                       Counter((row["entry_proof"], row["exit_proof"]) for row in selected).items())]}

    matrix, = [row for row in pool.load_json(original["original_matrix"]) if row["order"] == 44]
    market = pool.load_json(matrix["market_input"])["benchmark_04_input"]
    native = {}
    for strategy, run in matrix["strategies"].items():
        files = run["files"]
        ledger, posted = [pool.load_json(files[key]) for key in ("04_input.json", "04_report.json")]
        assert prior.build_report(ledger, market) == posted
        actual = prior.build_report(ledger, market | {prior.BENCH: isolated})
        assert actual == pool.load_json(latest["original_04"][strategy]["isolated_04_report"])
        checks = {}
        for i, month in enumerate(prior.SCOPE):
            result = {}
            for bucket, packet in (("formal", formal), ("isolated_remaining", isolated)):
                verdict = prior.benchmark_result(prior.BENCH, packet | {"periods": [packet["periods"][i]]}, ledger, posted["valuations"][i:i + 2])
                assert verdict["reason"] == "ELIGIBLE_MEMBER_RETURN_MISSING"
                expected = {r["security_id"] for r in (rows if bucket == "formal" else iso_missing) if r["month"] == month}
                assert set(verdict["missing_members"]) == expected
                result[bucket] = len(expected)
            checks[month] = result
        native[strategy] = checks

    sources = {"moderator_184_receipt": predecessor, "original_window": original_ref, "original_05_quotes": original["raw_05_quotes"],
               "official_04": latest["local_first_original_04"], "formal_packet": original["exact_same_pool_benchmark_input"],
               "isolated_packet": latest["isolated_benchmark"], "original_unresolved_seats": original["full_pool_refusal_and_seats"],
               "research_only_rights_policy": original["license"], "local_actions": prior.pin(action_file),
               "controller_public_evidence": latest["controller_public_evidence"], "local_sec_receipt": refused_before["archive_receipt"]}
    pool.check_ref(sources["controller_public_evidence"])
    sec = existing.previous.handoff.SEC
    receipt = pool.load_json(sources["local_sec_receipt"])
    assert receipt["bytes"] == sec.stat().st_size and receipt["status"] == "downloaded"
    manifest = existing.previous.handoff.FREE / "form25_manifest.jsonl"
    valid_accessions = {accession for row in PRIORITY for accession in row[4]}
    with manifest.open() as stream:
        manifests = [json.loads(line) for line in stream if any(accession in line for accession in valid_accessions)]
    with ZipFile(sec) as archive:
        candidates = shortlist(rows, archive, manifests, sources)
    return {"status": "FORMAL_195_AND_ISOLATED_184_EXACT_TRIAGE_NO_RETURNS_ADOPTED", "window": 44,
            "observed_at_utc": datetime.now(timezone.utc).isoformat(), "counts_by_primary_route": summary,
            "endpoint_counts_overlapping_primary_action_types": endpoint_counts, "original_04_exact_missing_set_replay": native,
            "sources": sources, "candidate_slots": candidates, "formal_missing": len(rows), "isolated_missing": len(iso_missing),
            "formal_rows_added": 0, "isolated_rows_added": 0, "strict_complete_return": None, "seats": rows,
            "route_scope": "A vendor action routes a future proof request. Neither corporate wealth nor fill eligibility is inferred from its presence."}


if __name__ == "__main__":
    label, = sys.argv[1:]
    destination = HERE / label
    assert destination.parent == HERE and label.startswith("run-")
    destination.mkdir()
    print(json.dumps(prior.save(destination / "RESULT.json", run()), ensure_ascii=False))
