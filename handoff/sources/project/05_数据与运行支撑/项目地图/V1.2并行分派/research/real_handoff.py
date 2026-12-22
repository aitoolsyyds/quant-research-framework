"""Publish bounded public evidence for Macy's and derive research-only judgment cards."""
import argparse
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, ROUND_DOWN
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
from zoneinfo import ZoneInfo
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[3]
P1 = HERE.parents[1] / "V1.2_P1共用测试包_1.0.0"
SEC = PROJECT / "因子研究与量化选股/研究数据/云端归档_2026-11-30/staging_raw"
CASE = HERE / "sources/case.json"
NY = ZoneInfo("America/New_York")
SCOPE = "bounded_public_historical_research"
POLICIES = {"value": "MACYS_BOOK_CASE_V1", "short_term": "MACYS_EARNINGS_CASE_V1"}
SPEC = spec_from_file_location("p1_contract", P1 / "verify.py")
p1 = module_from_spec(SPEC)
SPEC.loader.exec_module(p1)


def digest(body):
    return sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def verify_hash(packet, key, expected):
    body = dict(packet)
    actual = body.pop(key, None)
    p1.require(digest(body) == actual == expected, key.upper() + "_MISMATCH")


def stamp(moment):
    return moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def utc(value):
    p1.require(isinstance(value, str) and value.endswith("Z"), "UTC_TIMESTAMP_REQUIRED")
    return p1.time(value)


def ny_moment(day, clock):
    return datetime.combine(day, time.fromisoformat(clock), NY)


def sec_member(archive, member):
    with ZipFile(SEC / archive) as source:
        content = source.read(member)
    return json.loads(content), {"archive": str((SEC / archive).relative_to(PROJECT)),
                                 "member": member, "sha256": sha256(content).hexdigest()}


def load_sec(case):
    name = f"CIK{case['issuer_cik']}.json"
    submissions, submission_binding = sec_member("submissions.zip", name)
    companyfacts, facts_binding = sec_member("companyfacts.zip", name)
    p1.require(int(case["issuer_cik"]) == int(submissions["cik"]) == int(companyfacts["cik"]),
               "SECURITY_ID_CONFLICT")
    wanted = {case["annual_original_accession"], case["annual_correction_accession"]}
    wanted.update(row["accession"] for row in case["releases"])
    recent = submissions["filings"]["recent"]
    filings = {}
    for i, accession in enumerate(recent["accessionNumber"]):
        if accession not in wanted:
            continue
        p1.require(accession not in filings, "DUPLICATE_FILING")
        filings[accession] = {
            "accepted_at": stamp(utc(recent["acceptanceDateTime"][i])),
            "filed_date": recent["filingDate"][i],
            "form": recent["form"][i],
        }
    p1.require(filings.keys() == wanted, "MISSING_SEC_FILING")
    return filings, companyfacts["facts"]["us-gaap"], [submission_binding, facts_binding]


def annual_value(case, facts, accession, tag, unit, duration=False):
    rows = [row for row in facts[tag]["units"][unit]
            if row["accn"] == accession and row["end"] == case["annual_period"]
            and (not duration or row["start"] == case["annual_period_start"])]
    p1.require(len(rows) == 1, "ANNUAL_FACT_KEY_NOT_UNIQUE")
    return rows[0]["val"]


def version(case, family, evidence_id, rank, available, ingested, source, payload):
    return {
        "id": evidence_id,
        "data": {
            "instrument_id": case["instrument_id"], "document_id": family, "revision": rank,
            "published_at": source.get("published_minute"),
            "available_at": available, "effective_at": available, "ingested_at": ingested,
            "source": source, "payload": payload,
        },
    }


def market_sessions(case):
    rules = case["calendar"]
    first, last = map(date.fromisoformat, (rules["scope_from"], rules["scope_through"]))
    result = []
    for delta in range((last - first).days + 1):
        day = first + timedelta(days=delta)
        key = str(day)
        if day.weekday() >= 5 or key == rules["holiday"]:
            continue
        close = rules["early_close_et"] if key == rules["early_close"] else "16:00:00"
        result.append({"date": key, "open_at": stamp(ny_moment(day, "09:30:00")),
                       "close_at": stamp(ny_moment(day, close))})
    return result


def build_input(captured_at):
    utc(captured_at)
    case = p1.read(CASE)
    filings, facts, bindings = load_sec(case)
    original, corrected = (case[key] for key in ("annual_original_accession",
                                                 "annual_correction_accession"))
    shares = annual_value(case, facts, original, "CommonStockSharesOutstanding", "shares")
    versions = []
    for rank, accession, form, url in (
        (1, original, "10-K", case["annual_cover"]),
        (2, corrected, "10-Q", case["annual_correction_cover"]),
    ):
        filing = filings[accession]
        p1.require(filing["form"] == form, "UNEXPECTED_FILING_FORM")
        # The archive retains filing date and acceptance time. Use the next
        # New York date boundary for this retrospective sample.
        next_day = date.fromisoformat(filing["filed_date"]) + timedelta(days=1)
        available = stamp(ny_moment(next_day, "00:00:00"))
        versions.append(version(case, "FY2023_BASELINE", f"M-FY2023-REV{rank}", rank, available,
                                captured_at, {**filing, "accession": accession, "url": url,
                                              "clock_basis": "next_et_date_after_sec_filing_date"},
                                {"period_end": case["annual_period"], "shares": shares,
                                 "shares_accession": original,
                                 "equity_usd": annual_value(case, facts, accession,
                                                            "StockholdersEquity", "USD"),
                                 "net_income_usd": annual_value(case, facts, accession,
                                                                 "NetIncomeLoss", "USD", True)}))
    for release in case["releases"]:
        publication = utc(release["published_minute"])
        filing = filings[release["accession"]]
        p1.require(filing["form"] == "8-K" and filing["accepted_at"] >= release["published_minute"],
                   "RELEASE_ACCESSION_TIME_CONFLICT")
        available = stamp(publication + timedelta(minutes=1))
        source = {key: release[key] for key in ("accession", "published_minute",
                                                "public_url", "primary_url")}
        source.update(filing, clock_basis="public_press_release_end_of_displayed_minute")
        versions.append(version(case, "Q3_2024_DISCLOSURE", release["id"], release["revision"],
                                available, captured_at, source,
                                {**release["data"], "period_end": release["period_end"]}))
    sessions = market_sessions(case)
    market = {session["date"]: session for session in sessions}
    for quote in case["quotes"]:
        day = quote["date"]
        seen = utc(market[day]["close_at"])
        available = stamp(seen + timedelta(minutes=30))
        versions.append(version(case, "REGULAR_CLOSE", "M-CLOSE-" + day,
                                date.fromisoformat(day).toordinal(), available, captured_at,
                                {"url": quote["url"], "cross_reference": quote["cross_reference"],
                                 "clock_basis": "regular_session_close_plus_30m_model"},
                                {"close_usd": quote["close_usd"], "session_date": day,
                                 "close_at": stamp(seen), "price_type": "reported_regular_close"}))
    # Initial contemporaneous cover and two dated NYSE confirmations. Eligibility
    # stays within the manually checked case window and does not imply tradability.
    p1.require(filings[original]["filed_date"] < case["eligibility_case_from"],
               "QUALIFICATION_SOURCE_AFTER_START")
    versions.append(version(case, "LISTING", "M-XNYS-COMMON-2024", 1,
                            versions[0]["data"]["available_at"], captured_at,
                            {"url": case["annual_cover"], "clock_basis": "original_10k_cover"},
                            {key: case[key] for key in ("symbol", "exchange_mic", "asset_class",
                                                       "currency", "issuer_cik",
                                                       "eligibility_case_from",
                                                       "eligibility_case_through")}))
    body = {
        "correction_exhibit_url": case["annual_correction_exhibit"],
        "source_access_url": case["sec_access"],
        "source_clock_url": case["sec_timing"],
        "schema": "v12-research-evidence-input/1", "purpose": SCOPE,
        "instrument_id": case["instrument_id"], "captured_at": captured_at,
        "source_bindings": bindings, "case_sha256": sha256(CASE.read_bytes()).hexdigest(),
        "calendar_url": case["calendar"]["url"], "sessions": sessions, "versions": versions,
    }
    return {**body, "input_sha256": digest(body)}


def visible_version(rows, cutoff, usage):
    # Estimates lack a source publication timestamp. The P1 primitive requires
    # a lower bound, so give it effective availability for those rows.
    clock_rows = []
    for row in rows:
        data = row["data"]
        if usage == "verified_public_minute":
            p1.require(data.get("published_at") is not None and
                       data["source"]["clock_basis"] == "public_press_release_end_of_displayed_minute" and
                       utc(data["published_at"]) <= utc(data["available_at"]) <= utc(data["ingested_at"]),
                       "PUBLIC_CLOCK_UNVERIFIED")
        lower_bound = data["published_at"] or data["available_at"]
        clock_rows.append({**row, "data": {**data, "published_at": lower_bound}})
    return p1.evidence_at(clock_rows, cutoff, usage)


def publish(packet, expected, cutoff, usage):
    verify_hash(packet, "input_sha256", expected)
    p1.require(packet["schema"] == "v12-research-evidence-input/1" and packet["purpose"] == SCOPE,
               "SCOPE_MISMATCH")
    p1.require(usage in {"historical_research", "replay", "verified_public_minute"}, "INVALID_USAGE")
    decision = utc(cutoff)
    sessions = packet["sessions"]
    p1.require(sessions[0]["date"] <= str(decision.astimezone(NY).date()) <= sessions[-1]["date"],
               "CALENDAR_SCOPE_UNKNOWN")
    families = {}
    keys = set()
    ids = set()
    for row in packet["versions"]:
        data = row["data"]
        family = data["document_id"]
        key = (family, data["revision"])
        p1.require(row["id"] not in ids and key not in keys, "DUPLICATE_EVIDENCE_VERSION")
        p1.require(data["instrument_id"] == packet["instrument_id"], "SECURITY_ID_CONFLICT")
        keys.add(key)
        ids.add(row["id"])
        for field in ("available_at", "effective_at", "ingested_at"):
            utc(data[field])
        if data["published_at"] is not None:
            utc(data["published_at"])
        p1.require(utc(data["available_at"]) <= utc(data["ingested_at"]),
                   "EVIDENCE_TIME_CONFLICT")
        if usage == "verified_public_minute" and data["source"]["clock_basis"] != (
            "public_press_release_end_of_displayed_minute"
        ):
            continue
        families.setdefault(family, []).append(row)
    eligible = {}
    for family, rows in families.items():
        try:
            row_id = visible_version(rows, cutoff, usage)
        except p1.Rejection as error:
            if str(error) == "EVIDENCE_UNAVAILABLE":
                continue
            raise
        eligible[family] = next(row for row in rows if row["id"] == row_id)
    body = {"publisher": "05", "purpose": SCOPE, "as_of": cutoff, "usage": usage,
            "instrument_id": packet["instrument_id"], "input_sha256": expected,
            "evidence": eligible, "sessions": sessions,
            "availability_precision": "historical estimate or verified minute end; inspect each row",
            "execution_eligible": False}
    return {**body, "snapshot_sha256": digest(body)}


def assess(snapshot, path):
    data = {key: row["data"]["payload"] for key, row in snapshot["evidence"].items()}
    disclosures = data.get("Q3_2024_DISCLOSURE", {})
    fiscal = data.get("FY2023_BASELINE", {})
    listing = data.get("LISTING", {})
    quote = data.get("REGULAR_CLOSE", {})
    cutoff = utc(snapshot["as_of"])
    local_date = str(cutoff.astimezone(NY).date())
    eligible = bool(listing and listing["asset_class"] == "common_stock"
                    and listing["exchange_mic"] == "XNYS"
                    and listing["eligibility_case_from"] <= local_date
                    <= listing["eligibility_case_through"])
    windows = [s for s in snapshot["sessions"] if utc(s["open_at"]) > cutoff]
    result = {"issuer_cik": listing.get("issuer_cik"), "symbol": listing.get("symbol"),
              "exchange_mic": listing.get("exchange_mic"), "eligible_case": eligible,
              "decision": "insufficient_evidence", "reason_codes": [],
              "case_buy_price_cap": None, "buy_price_cap": None, "currency": "USD",
              "valid_until": None, "case_next_session_open": None,
              "supporting_evidence": [], "counter_evidence": [],
              "reported_close": quote or None}
    if not eligible:
        result["reason_codes"] = ["HISTORICAL_LISTING_NOT_ESTABLISHED"]
        return result
    if path == "short_term":
        result["supporting_evidence"] = ["issuer_final_results"] if disclosures.get("phase") == "final" else []
        result["reason_codes"] = ["NO_VERIFIED_PRE_RELEASE_EPS_CONSENSUS",
                                  "NO_POINT_IN_TIME_EXECUTABLE_QUOTE"]
        if disclosures.get("phase") != "final":
            result["reason_codes"].append("NO_FINAL_EPS")
        result["counter_evidence"] = (
            ["fy_eps_guidance_cut", "q3_expense_adjustment"] if disclosures.get("phase") == "final"
            else ["earnings_delayed_and_accounts_under_investigation"] if disclosures else []
        )
        return result
    if disclosures:
        result.update(decision="watch", reason_codes=["REASSESS_VALUATION_AFTER_ACCOUNTING_CORRECTION"],
                      counter_evidence=["expense_disclosure_invalidates_original_case"])
        return result
    if not fiscal or not quote or not windows:
        result["reason_codes"] = ["ANNUAL_BASELINE_OR_PRICE_OR_CALENDAR_MISSING"]
        return result
    last_session = max((s for s in snapshot["sessions"] if utc(s["close_at"]) <= cutoff),
                       key=lambda s: s["date"], default=None)
    if last_session is None or quote["session_date"] != last_session["date"]:
        result["reason_codes"] = ["LATEST_CLOSED_SESSION_PRICE_MISSING"]
        return result
    cap = (Decimal(fiscal["equity_usd"]) / Decimal(fiscal["shares"]) * Decimal("1.20")).quantize(
        Decimal("0.01"), rounding=ROUND_DOWN)
    is_candidate = Decimal(quote["close_usd"]) <= cap
    result.update(decision="candidate" if is_candidate else "reject",
                  reason_codes=["PRICE_WITHIN_CASE_CAP" if is_candidate else "PRICE_ABOVE_CASE_CAP"],
                  case_buy_price_cap=str(cap), valid_until=windows[0]["close_at"],
                  case_next_session_open=windows[0]["open_at"],
                  supporting_evidence=["original_annual_book_value", "reported_regular_close"],
                  counter_evidence=["annual_net_income_positive_but_low_relative_to_book",
                                    "annual_book_value_is_stale_and_is_not_fair_value"])
    return result


def judge(snapshot, expected, path, previous=None, previous_id=None, *,
          policy_id=None, close_state=None):
    verify_hash(snapshot, "snapshot_sha256", expected)
    p1.require(snapshot["publisher"] == "05" and snapshot["purpose"] == SCOPE,
               "SCOPE_MISMATCH")
    p1.require(path in POLICIES, "INVALID_PATH")
    for family, row in snapshot["evidence"].items():
        p1.require(row["data"]["document_id"] == family
                   and row["data"]["instrument_id"] == snapshot["instrument_id"],
                   "EVIDENCE_ID_CONFLICT")
        visible_version([row], snapshot["as_of"], snapshot["usage"])
    if policy_id is None:
        p1.require(close_state is None, "CURRENT_01_POLICY_REQUIRED_FOR_CLOSE_STATE")
        case = assess(snapshot, path)
    else:
        p1.require(previous is None and previous_id is None, "CURRENT_01_PREVIOUS_CARD_NOT_ADMITTED")
        if policy_id == "US_XNAS_COMMON_REVIEW_V2":
            from current_common_stock_rollover import assess as assess_current
        else:
            from current_common_stock import assess as assess_current
        case = assess_current(snapshot, path, policy_id, close_state,
                              project=PROJECT, publish=publish, require=p1.require, utc=utc, ny=NY)
    card = {"publisher": "01", "purpose": SCOPE, "path": path, "policy_id": policy_id or POLICIES[path],
            "decision_at": snapshot["as_of"], "time_mode": snapshot["usage"],
            "instrument_id": snapshot["instrument_id"], "snapshot_sha256": expected,
            "evidence_ids": {key: row["id"] for key, row in snapshot["evidence"].items()},
            "invalidation_rule": "revise_on_new_disclosure_or_expiry",
            "execution_eligible": False, **case}
    card["card_id"] = digest(card)
    change = None
    p1.require((previous is None) == (previous_id is None), "PREVIOUS_CARD_AND_ID_REQUIRED")
    if previous is not None:
        verify_hash(previous, "card_id", previous_id)
        p1.require(previous["instrument_id"] == card["instrument_id"] and previous["path"] == path
                   and previous["purpose"] == SCOPE and previous["time_mode"] == card["time_mode"]
                   and utc(previous["decision_at"]) < utc(card["decision_at"]),
                   "PREVIOUS_CARD_SCOPE_MISMATCH")
        action = "revise"
        if previous["decision"] == "candidate" and card["decision"] != "candidate":
            action = "withdraw" if utc(card["decision_at"]) < utc(previous["valid_until"]) else "expire"
        change = {"action": action, "supersedes": previous_id,
                  "replacement": card["card_id"], "effective_at": card["decision_at"]}
    return {"card": card, "change": change}


def publish_research(db, request, *, policy, resolve, review_terms, version, published_at,
                     received_at, effective_at):
    """Only the host resolves current observations. Never promote a replay card."""
    from domains.investment import judgment
    required = {"judgment_id", "account_id", "strategy_id", "policy_version", "path",
                "instrument_id", "rule_version", "reason", "decision_at", "valid_until",
                "claim", "hypothesis"}
    if type(request) is not dict or request.keys() != required:
        raise ValueError("UNSUPPORTED_RESEARCH_SOURCE")
    terms = review_terms(request["judgment_id"], version, request["decision_at"])
    return judgment.publish(db, request, resolve=resolve, policy=policy, terms=terms, version=version,
                            published_at=published_at, received_at=received_at, effective_at=effective_at)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("build-input")
    build.add_argument("--captured-at", required=True)
    pub = commands.add_parser("publish")
    pub.add_argument("input", type=Path)
    pub.add_argument("--expected-sha256", required=True)
    pub.add_argument("--as-of", required=True)
    pub.add_argument("--usage", choices=("historical_research", "replay", "verified_public_minute"),
                     default="historical_research")
    dec = commands.add_parser("judge")
    dec.add_argument("snapshot", type=Path)
    dec.add_argument("--expected-sha256", required=True)
    dec.add_argument("--path", choices=tuple(POLICIES), required=True)
    dec.add_argument("--previous", type=Path)
    dec.add_argument("--previous-id")
    dec.add_argument("--policy-id", help="Use an explicit current research-review policy version.")
    dec.add_argument("--close-state", type=Path, help="Read only from the original 05 close registry or its bound copy.")
    args = parser.parse_args()
    if args.command == "build-input":
        output = build_input(args.captured_at)
    elif args.command == "publish":
        output = publish(p1.read(args.input), args.expected_sha256, args.as_of, args.usage)
    else:
        previous = p1.read(args.previous)["card"] if args.previous else None
        output = judge(p1.read(args.snapshot), args.expected_sha256, args.path,
                       previous, args.previous_id, policy_id=args.policy_id, close_state=args.close_state)
    print(json.dumps(output, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
