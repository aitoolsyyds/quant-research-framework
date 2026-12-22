"""Audit dated venue evidence on frozen window 44 memberships and opening requests."""
from collections import Counter, defaultdict
import csv
from datetime import datetime
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
import sys

from bs4 import BeautifulSoup


HERE = Path(__file__).resolve().parent
spec = spec_from_file_location("_prior_dated_venue_review", HERE.parent / "trace.py")
trace = module_from_spec(spec)
spec.loader.exec_module(trace)
prior, pool = trace.prior, trace.pool
DATA = trace.V1.parent
INTERVAL_ARCHIVE = DATA / "历史资格研究批次与归档边界_2026-11-30"
POINT_ARCHIVE = DATA / "历史纳斯达克资格与价格分段_2026-11-30"
MONTHS = {"202108": "2021-08-31", "202109": "2021-09-30", "202110": "2021-10-29"}
FALLBACK = "LAST_LISTED_METADATA_PLUS_NO_OMITTED_EVENTS_ASSUMPTION"
PAIRED = "PAIRED_EXCHANGE_EVENTS_PLUS_LIFE"
FUTURE_PAIR = "FIRST_VENDOR_PAIR_AFTER_CUTOFF"
PAST_PAIR = "VENDOR_PAIR_ON_OR_BEFORE_CUTOFF"


def pinned(path, digest):
    return pool.load_json({"path": str(path), "sha256": digest})


def csv_rows(ref):
    with pool.check_ref(ref).open(newline="", encoding="utf-8") as stream:
        return list(csv.DictReader(stream))


def raw_text(path):
    return re.sub(r"\s+", " ", BeautifulSoup(path.read_bytes(), "html.parser").get_text(" ", strip=True)).replace("\xa0", " ")


def frozen_benchmark(ref):
    periods = pool.load_json(ref)["periods"]
    result = {}
    for period in periods:
        mark = prior.instant(period["eligibility"]["as_of"])
        month = mark.strftime("%Y%m")
        members = period["eligibility"]["members"]
        returns = period["member_gross_returns"]
        assert mark.date().isoformat() == MONTHS[month] and month not in result
        assert len(members) == len(set(members)) and set(returns) == set(members)
        result[month] = (set(members), {key for key, value in returns.items() if value is None})
    return result


def vendor_evidence(ref, sources, frozen):
    rows = pool.group_table(ref, [("score_month", "in", list(map(int, MONTHS))), ("eligible", "==", True)], None)
    grouped = defaultdict(list)
    for row in rows:
        grouped[str(row["score_month"])].append(row["security_id"])
    assert all(set(grouped[m]) == frozen[m][0] and len(grouped[m]) == len(frozen[m][0]) for m in MONTHS)
    assert sum(map(len, grouped.values())) == len(rows) == 9250

    events, intervals = defaultdict(list), defaultdict(list)
    for event in csv_rows(sources["paired_events"]):
        assert event["pair_valid"] == "True"
        if event["event_family"] == "exchange":
            events[event["ticker"]].append(event)
    for interval in csv_rows(sources["venue_intervals"]):
        intervals[interval["security_id"]].append(interval)
    indexed = {}
    for row in rows:
        month, security = str(row["score_month"]), row["security_id"]
        day, symbol = MONTHS[month], row["ticker_canonical"]
        assert str(row["eligibility_asof_session"]) == day
        actual, = [r for r in intervals[security] if r["start_date"] <= day
                   and (not r["end_date_inclusive"] or day <= r["end_date_inclusive"])]
        assert actual["exchange"] == row["exchange_reconstructed"] == "NASDAQ"
        assert actual["ticker"] == symbol
        pairs = events[symbol]
        assert bool(pairs) == row["venue_has_paired_history_events"]
        assert row["venue_evidence_basis"] == (PAIRED if pairs else FALLBACK)
        if not pairs:
            basis = FALLBACK
        elif any(event["date"] <= day for event in pairs):
            assert actual["left_boundary_basis"] == "EXCHANGE_EVENT"
            basis = PAST_PAIR
        else:
            assert min(pairs, key=lambda event: event["date"])["from_value"] == actual["exchange"]
            basis = FUTURE_PAIR
        indexed[month, security] = {
            "symbol": symbol,
            "frozen_basis": row["venue_evidence_basis"],
            "paired_event_timing": basis,
            "life_start_evidence": row["life_start_evidence"],
            "interval_left_boundary": actual["left_boundary_basis"],
            "eligibility_asof_utc": datetime.fromisoformat(row["eligibility_asof_utc"]).isoformat(),
        }
    return indexed


def interval_evidence(index, master_by_symbol):
    manifest_path = INTERVAL_ARCHIVE / "F3_fixed_manifest.json"
    manifest = prior.read(manifest_path)
    claim_ref, = [r for r in manifest["artifacts"] if r["relative_path"] == "derived/issuer_reported_intervals.json"]
    claims = pool.load_json(claim_ref)
    expected = {"META": "ClassA", "CERT": "common", "APVO": "common", "LQDA": "LiquidiaCorp_common"}
    verified, documents = {}, {}
    for claim in claims:
        symbol = claim["vendor_request_code"]
        for month, cutoff in MONTHS.items():
            if not claim["claimed_start"] <= cutoff <= claim["data_preparation_end_cap"]:
                continue
            master = master_by_symbol[symbol]
            key = (month, master["security_id"])
            assert key in index and index[key]["symbol"] == symbol
            assert int(master["current_company_cik_candidate"]) == claim["issuer_cik"]
            assert claim["security_class"] == expected[symbol] and claim["venue"].startswith("Nasdaq")
            assert master["category"] == ("Domestic Common Stock Primary Class" if symbol == "META" else "Domestic Common Stock")
            assert not claim["independently_complete_daily_eligibility"]
            doc_path = Path(claim["source_path"])
            if doc_path not in documents:
                sealed, = [r for r in manifest["artifacts"] if r["path"] == str(doc_path)]
                assert sealed["sha256"] == claim["source_sha256"]
                documents[doc_path] = (sealed, raw_text(pool.check_ref(sealed)))
            document, body = documents[doc_path]
            start, quote = claim["source_character_offset"], claim["exact_source_sentence"]
            assert body[start:start + len(quote)] == quote
            assert key not in verified
            verified[key] = {
                "claim_id": claim["claim_id"], "symbol": symbol, "reported_alias": claim["actual_public_ticker"],
                "start_date": claim["claimed_start"], "conservative_end_date": claim["data_preparation_end_cap"],
                "security_class": claim["security_class"], "issuer_cik": claim["issuer_cik"],
                "source": document, "source_url": claim["source_url"], "source_character_offset": start,
                "accepted_at_utc": claim["public_acceptance_at_utc"],
                "source_public_by_model_cutoff": prior.instant(claim["public_acceptance_at_utc"]) <=
                prior.instant(index[key]["eligibility_asof_utc"]),
            }
    assert len(claims) == 8 and len(verified) == 12 and len(documents) == 4
    return verified, {"f3_fixed_manifest": prior.pin(manifest_path), "f3_explicit_issuer_interval_index": claim_ref}


def point_evidence(index, master_by_symbol):
    # Retain the local F2 start event and the already-accepted NN regulatory/venue handoff.
    directory = POINT_ARCHIVE / "derived"
    obs_path = directory / "security_observations.json"
    source_path = directory / "source_registry.json"
    record, = [r for r in prior.read(obs_path) if r["source_id"] == "Enact_2021_10K.html"
               and r["evidence_kind"] == "RETROSPECTIVE_START_EVENT"]
    source, = [r for r in prior.read(source_path) if r["source_id"] == record["source_id"]]
    master = master_by_symbol["ACT"]
    assert int(master["current_company_cik_candidate"]) == int(record["issuer_cik"])
    assert master["category"] == "Domestic Common Stock"
    assert "the date our common shares commenced trading on the Nasdaq Stock Market" in raw_text(pool.check_ref(source))
    act_keys = {key for key, row in index.items() if key[1] == master["security_id"] and
                MONTHS[key[0]] >= record["date"] and row["symbol"] == "ACT"}
    assert len(act_keys) == 2 and not record["continuous_membership_verified"]
    receipt_path = HERE.parents[1] / "CONTROLLER_IEC_RAVN_NN_ORIGINAL_PUBLIC_2026-12-09.json"
    receipt_sha = "dd7782d7211e9ec3853f4f3624042866f9149860bfb62bd7ffc386c96ecdb481"
    notice = pinned(receipt_path, receipt_sha)["NN"]
    nn_key = ("202110", notice["permanent_security_id"])
    assert index[nn_key]["symbol"] == notice["to_symbol"]
    assert MONTHS[nn_key[0]] == notice["market_symbol_change_session"]
    assert prior.instant(notice["market_announced_effective_at_utc"]) < prior.instant(index[nn_key]["eligibility_asof_utc"])
    assert {notice["from_cusip"], notice["to_cusip"]} <= set(master_by_symbol["NN"]["cusips"].split())
    assert notice["permanent_security_id"] == master_by_symbol["NN"]["security_id"]
    return act_keys, {nn_key}, {
        "issuer_start_only": {"original": source, "observation": record, "covered_starts": sorted(act_keys)},
        "dated_exchange_transition_at_cutoff": {"typed_accepted_receipt": prior.pin(receipt_path),
                                                  "source_scope": "Existing controller public original readback",
                                                  "record": notice, "covered_point": nn_key},
        "f2_observations": prior.pin(obs_path), "f2_source_registry": prior.pin(source_path),
    }


def baseline_and_requests(volume):
    original = pool.load_json(volume["original_window"])
    accepted = pool.load_json(volume["latest_178_baseline"])
    formal = frozen_benchmark(original["exact_same_pool_benchmark_input"])
    isolated = frozen_benchmark(accepted["isolated_benchmark"])
    assert all(formal[m][0] == isolated[m][0] and isolated[m][1] <= formal[m][1] for m in MONTHS)
    assert [sum(len(b[m][1]) for m in MONTHS) for b in (formal, isolated)] == [195, 178]

    def endpoint_key(row):
        return row["date"], row["frozen_mic"], row["security_id"]

    csv_index = {endpoint_key(row): row for row in csv_rows(volume["requests_csv"])}
    endpoints = {}
    for endpoint in volume["endpoints"]:
        key = endpoint_key(endpoint)
        assert key not in endpoints
        refs = [(str(ref["score_month"]), endpoint["security_id"], ref["side"]) for ref in endpoint["affected_sides"]]
        sides = Counter(side for _, _, side in refs)
        for month, security, side in refs:
            assert security in isolated[month][1] and side in {"entry", "exit"}
        assert len(refs) == int(csv_index[key]["reference_count"])
        assert all(sides[side] == int(csv_index[key][f"{side}_reference_count"]) for side in ("entry", "exit"))
        endpoints[key] = refs
    assert set(endpoints) == set(csv_index) and len(endpoints) == 106
    assert sum(map(len, endpoints.values())) == 146
    assert len({(m, sec) for refs in endpoints.values() for m, sec, _ in refs}) == 119
    return formal, isolated, endpoints, {
        "formal_benchmark_input": original["exact_same_pool_benchmark_input"],
        "accepted_isolated_benchmark_input": accepted["isolated_benchmark"],
    }


def by_endpoint(endpoints, predicate):
    hits = {key: [(m, sec, side) for m, sec, side in refs if predicate((m, sec))]
            for key, refs in endpoints.items()}
    hits = {key: refs for key, refs in hits.items() if refs}
    return {
        "endpoints": len(hits), "entry_exit_references": sum(map(len, hits.values())),
        "security_months": len({(m, sec) for refs in hits.values() for m, sec, _ in refs}),
        "endpoints_by_date": dict(sorted(Counter(key[0] for key in hits).items())),
    }


def run(output):
    trace_path = HERE.parent / "run-moderator-001/RESULT.json"
    receipt = pinned(trace_path, "b2305f6358a7f674e206f97aceaff1ff3992db050c95a52a1b625821a5cb22f5")
    volume = pinned(trace.VOLUME_119, trace.VOLUME_SHA)
    conflict = pinned(trace.VENUE_REVIEW, trace.VENUE_SHA)
    native = receipt["native_02_trace"]
    formal, isolated, endpoints, benchmark_refs = baseline_and_requests(volume)
    index = vendor_evidence(native["native_02_membership"], native["sources"], formal)
    master = {r["ticker"]: r for r in csv_rows(native["sources"]["source_master"])}
    issuer, issuer_refs = interval_evidence(index, master)
    act, nn, extra = point_evidence(index, master)

    flags = {(r["date"], r["frozen_mic"], r["security_id"]) for r in conflict["affected_frozen_rows"]}
    flagged_keys = {(m, sec) for key in flags for m, sec, _ in endpoints[key]}
    assert len(flags) == 12 and flagged_keys == {(m, sec) for m in MONTHS for sec in trace.PERMANENT}
    assert all(index[key]["paired_event_timing"] == FALLBACK and key not in (set(issuer) | nn)
               and index[key]["interval_left_boundary"] == "LEFT_CENSORED_COVERAGE_NO_LISTED_EVENT" for key in flagged_keys)

    groups = {
        "last_listed_metadata_no_omitted_events_assumption": {key for key, r in index.items() if r["frozen_basis"] == FALLBACK},
        "any_paired_vendor_event": {key for key, r in index.items() if r["frozen_basis"] == PAIRED},
        "first_paired_vendor_event_after_cutoff": {key for key, r in index.items() if r["paired_event_timing"] == FUTURE_PAIR},
        "paired_vendor_event_on_or_before_cutoff": {key for key, r in index.items() if r["paired_event_timing"] == PAST_PAIR},
        "vendor_explicit_listed_event_life_start": {key for key, r in index.items() if r["life_start_evidence"] == "EXPLICIT_LISTED"},
        "vendor_left_censored_life_start": {key for key, r in index.items() if r["life_start_evidence"] == "ALREADY_LISTED_COVERAGE_INITIATION"},
        "issuer_explicit_retrospective_interval": set(issuer),
        "same_issuer_interval_source_public_by_original_cutoff": {key for key, row in issuer.items() if row["source_public_by_model_cutoff"]},
        "exchange_transition_at_cutoff_observed_in_prior_controller_receipt": nn,
        "issuer_start_prior_to_cutoff_without_continuous_statement": act,
        "explicit_interval_or_dated_exchange_support": set(issuer) | nn,
        "local_daily_authoritative_listing_master_readback": set(),
        "known_issuer_or_regulatory_conflicting_admissions": flagged_keys,
        "no_explicit_interval_or_dated_exchange_support_and_no_reviewed_conflict": set(index) - set(issuer) - nn - flagged_keys,
    }
    assert len(groups["last_listed_metadata_no_omitted_events_assumption"]) == 6262
    assert len(groups["first_paired_vendor_event_after_cutoff"]) == 1026
    summary = {}
    for name, keys in groups.items():
        summary[name] = {
            "rows": len(keys), "unique_ids": len({security for _, security in keys}),
            "rows_by_score_month": {month: sum(m == month for m, _ in keys) for month in MONTHS},
            "original_opening_request_overlap": by_endpoint(endpoints, keys.__contains__),
            "cross_vendor_timing_counts": dict(sorted(Counter(index[key]["paired_event_timing"] for key in keys).items())),
        }
    assert summary["known_issuer_or_regulatory_conflicting_admissions"]["original_opening_request_overlap"]["endpoints"] == 12
    assert summary["last_listed_metadata_no_omitted_events_assumption"]["original_opening_request_overlap"]["endpoints"] == 91
    assert summary["any_paired_vendor_event"]["original_opening_request_overlap"]["endpoints"] == 15
    outcome = {
        "status": "READ_ONLY_FROZEN_QUALIFICATION_SOURCE_COVERAGE_AUDIT",
        "scope": "Frozen Window 44 three cutoff pools, with original 106 opening request keys and the named, existing local source corpus.",
        "cutoff_dates": MONTHS,
        "formal_pool": {"rows": len(index), "unique_ids": len({sec for _, sec in index}),
                        "counts_by_month": {m: len(v[0]) for m, v in formal.items()},
                        "every_original_04_frozen_member_key_equals_original_02_eligible_key": True},
        "formal_return_gaps": {m: len(v[1]) for m, v in formal.items()},
        "accepted_isolated_return_gaps": {m: len(v[1]) for m, v in isolated.items()},
        "original_opening_requests": by_endpoint(endpoints, lambda key: True),
        "no_dated_daily_master_coverage_reason": "No authoritative per-day master covering the frozen cutoffs was present in the reviewed stored evidence. No negative daily listing result is inferred.",
        "evidence_counts": summary,
        "explicit_interval_matches": [{"score_month": m, "security_id": sec, **issuer[m, sec]} for m, sec in sorted(issuer)],
        "point_evidence": extra,
        "conflicts": {
            sec: {"symbol": next(s for s, number in trace.SECURITIES.items() if sec == f"SHARADAR:{number}"),
                  "cutoff_trace": {m: index[m, sec] for m in MONTHS},
                  "affected_endpoints": [key for key in sorted(flags) if key[2] == sec],
                  "source_packet": next(row for row in conflict["evidence"].values() if row["security_id"] == sec)}
            for sec in sorted(trace.PERMANENT)
        },
        "master_request": receipt["request_csv"],
        "next_evidence": "Obtain the three historical cutoff-date Nasdaq primary listing masters and their coverage/rights metadata, plus dated CUSIP/class identifiers. For each of 12 conflicts, first resolve execution-date identity and primary venue against same-date Nasdaq and OTC records. For the distinct 94 existing opening keys without these specific known contradictions, the original open clock and executable unit evidence still applies. Any accepted change of the common denominator needs separate authorization and original 02/03/04 acceptance.",
        "pins": {"audited_program": prior.pin(Path(__file__)), "original_02_membership": native["native_02_membership"],
                 "native_02_sources": native["sources"], "native_02_venue_builder": native["native_venue_builder"],
                 "native_02_eligibility_builder": native["native_02_eligibility_builder"],
                 "prior_dated_venue_trace": prior.pin(trace_path), "original_opening_triage": prior.pin(trace.VOLUME_119),
                 "original_opening_request_csv": volume["requests_csv"], "prior_conflict_evidence": prior.pin(trace.VENUE_REVIEW),
                 **benchmark_refs, **issuer_refs},
        "strategy_or_ranking_run": False,
        "official_inputs_edited": False,
        "network_requests": 0,
    }
    pool.check_ref(receipt["request_csv"])
    with output.open("x", encoding="utf-8") as stream:
        json.dump(outcome, stream, ensure_ascii=False, allow_nan=False, indent=2)
        stream.write("\n")


if __name__ == "__main__":
    name, = sys.argv[1:]
    if not re.fullmatch(r"run-[A-Za-z0-9-]+", name):
        raise SystemExit("Supply a fresh private run-NAME directory.")
    target = HERE / name
    target.mkdir()
    run(target / "RESULT.json")
