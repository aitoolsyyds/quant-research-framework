"""Classify the 51 Wave35 candidates by exact historical security and decision cutoff."""
from collections import Counter, defaultdict
from datetime import datetime
from hashlib import file_digest
from pathlib import Path
import csv
import json
import re

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
SELECTION = HERE.parent
PROJECT = HERE.parents[4]
ROOT = PROJECT / "02_因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01"
MONTHS = (202012, 202101, 202102)
DATES = {"2020q3": ("2020-09-15", "2020-10-02"), "2020q4": ("2020-12-15", "2021-01-08"),
         "2021q1": ("2021-03-15", "2021-04-02")}
UNIT = "UNIT_OR_PAIRED_SECURITY_BEFORE_CUTOFF"
COMMON = "COMMON_AT_CUTOFF_13F_UNIT_IS_PREDECESSOR"
LATE = "ONLY_LATER_OR_AMBIGUOUS_EXACT_CLASS"
PINS = {
    "wave35_census": (SELECTION / "wave35/WINDOW_CENSUS.csv", "d8c8fde9af8ed81c6945910dc0c4c455dd90dd55273bff7f6cb6b58db3cf5076"),
    "wave35_receipt": (SELECTION / "wave35/RESULT.json", "ec2f1ee8e92744ed82f47fd3e577ce73e4f5608bb6d59c5bd9e8ba580d52fdcc"),
    "listing_life": (ROOT / "derived/listing_life_boundaries.csv", "d7ed8a024293e262d56a0e7e37aa91b51e10f5e31903be9e89e622e006f68796"),
    "paired_events": (ROOT / "derived/paired_historical_events.csv", "8c11df95fcf580d952b5653e36a7cf39389b730d6446905c357bc7e6379167f2"),
    "venue_intervals": (ROOT / "derived/exchange_intervals_vendor_reconstruction.csv", "c925e478a5321b31885cf2edfb3dc6ea925425b0a5e199db821cff7100ee8d5f"),
}
CONFLICTS = ("CUSED_LATE", "NO_EXACT_REGISTERED_CLASS", "PAIR_EVENT_NOT_PROVEN")


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def fingerprint(path, expected=None):
    with path.open("rb") as stream:
        sha = file_digest(stream, "sha256").hexdigest()
    require(expected in (None, sha), f"SOURCE_CHANGED:{path}")
    return {"path": str(path), "sha256": sha, "bytes": path.stat().st_size}


def bound(ref):
    path = Path(ref["path"])
    got = fingerprint(path, ref["sha256"])
    require(got["bytes"] == ref.get("bytes", got["bytes"]), f"SOURCE_SIZE_CHANGED:{path}")
    return path


def load(path):
    return json.loads(path.read_bytes())


def rows(path):
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


def write_csv(name, values):
    with (HERE / name).open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(values[0]))
        writer.writeheader()
        writer.writerows(values)


def sec_roots_and_earliest(public, symbol, keys, cutoff):
    bound_sources = []
    token = re.compile(rf"(?<![A-Z0-9]){re.escape(symbol)}(?![A-Z0-9])")
    for key in keys:
        filing = public["SEC"][key]
        if "error" in filing or filing["acceptanceDateTime"][:19] >= cutoff[:19]:
            continue
        matches = []
        for row in filing["listing_table_rows"]:
            if len(row) == 3 and row[1] == symbol and re.search(r"units?|paired|shares|common stock", row[0], re.I):
                matches.append(("SEC_REGISTERED_COVER", row[0], row[-1]))
        if filing["form"] == "424B4":
            for line in filing["prospectus_class_statements"]:
                if token.search(line) and re.search(r"our units|of the units|units.*subunits", line, re.I):
                    matches.append(("SEC_PROSPECTUS_NAMED_SYMBOL", line[:270], "Nasdaq"))
        for kind, label, venue in matches:
            bound_sources.append({"source": filing["url"], "public_at": filing["acceptanceDateTime"],
                                  "kind": kind, "type_text": label, "venue": venue})
    return bound_sources


def exchange_doc(doc):
    require(doc and "error" not in doc, "NASDAQ_CORE_ARTIFACT_MISSING")
    text = "\n".join(doc["notice_lines"])
    day = datetime.strptime(doc["notice_lines"][0], "%A, %B %d, %Y").date().isoformat()
    return doc["url"], day, text


def unit_class(symbol, stable, row, meta, quotes, public, additions, policy, known):
    sec_hits = sec_roots_and_earliest(public, symbol, public["source_binding"][stable][row["score_month"]],
                                      quotes["eligibility_asof_utc"])
    exact = [s for s in sec_hits if re.search(r"units?|paired", s["type_text"], re.I)]
    cusips = meta["cusips"].split()
    unit_cusips = {r["cusip"] for r in known}
    old = next(iter(unit_cusips)) if len(unit_cusips) == 1 else None
    vendor_ticker = row["frozen_ticker"]
    if vendor_ticker == "PCTTU":
        old = "778675207"
    supplement = additions["SEC"].get(vendor_ticker)
    if supplement and "error" not in supplement and supplement["source_document_date"] < row["decision_session"]:
        # These separately checked primary documents give the named issue and its class.
        exact.insert(0, {"source": supplement["url"], "public_at": supplement["source_document_date"],
                        "kind": "SEC_CHECKED_HISTORICAL_EVENT", "type_text": policy["separate_legal_categories"].get(
                            vendor_ticker, "COMPOSITE_UNIT"), "venue": "Nasdaq"})
    exact = [r for r in exact if "NASDAQ" in r["venue"].upper()]
    primary = exact[0] if exact else None
    exchange = additions["NASDAQ"].get(vendor_ticker) or public["NASDAQ"].get(vendor_ticker)
    exchange_ref = None
    if exchange:
        url, at, text = exchange_doc(exchange)
        exchange_ref = {"source": url, "public_day": at, "named_unit": bool(re.search(
                          rf"(?<![A-Z0-9]){re.escape(symbol)}(?![A-Z0-9])", text)), "cusip_seen": old in text if old else False,
                        "available_before_decision": at < row["decision_session"]}
    historical_cusip = old if old in cusips else None
    state = UNIT if primary and historical_cusip else LATE
    reason = "Named issue has public class evidence before cutoff, historical CUSIP joins the frozen ID, effective venue shown."
    if state == LATE:
        reason = "Missing issuer named and venue-specific class publication before cutoff or unique historical CUSIP."
    # A source can establish type beforehand while Nasdaq's later lifecycle notice confirms the CUSIP at a later date.
    temporal_scope = "earlier or same-quarter public identity; exchange post-window identity only if marked"
    if historical_cusip and not any(r["cusip"] == historical_cusip and r["run_date"] < row["decision_session"]
                                   and r["status"] != "DELETED" for r in known):
        temporal_scope = "pre-cutoff issuer title; exact CUSIP bind may depend on archive and later corroboration"
    return {"state": state, "historical_symbol": symbol, "historical_cusip": historical_cusip,
            "class": policy["separate_legal_categories"].get(vendor_ticker, "COMPOSITE_UNIT"),
            "issuer_class_sources": exact, "marketplace_notice": exchange_ref,
            "historical_venue": "Nasdaq" if primary else None,
            "normalized_effective_from": policy["effective_overrides_by_unit"].get(vendor_ticker, quotes["life_start_date"]),
            "temporal_scope": temporal_scope, "reason": reason}


def common_class(row, meta, events, public, additions, policy, known):
    ticker, cutoff = row["frozen_ticker"], row["decision_session"]
    old_case = policy["older_common"].get(ticker)
    transition = policy["official_common_transitions"].get(ticker)
    all_cusips = meta["cusips"].split()
    if transition:
        prev_ticker, symbol, predecessor, historical_cusip, effective = transition
        url, public_day, notice = exchange_doc(public["NASDAQ"][ticker])
        require(f"{historical_cusip}" in notice and re.search(rf"\b{symbol}\b", notice),
                f"NASDAQ_SUCCESSOR_SYMBOL_AND_CUSIP_MISSING:{ticker}")
        require(historical_cusip in all_cusips and predecessor in all_cusips,
                f"FROZEN_CUSIP_CHAIN_MISMATCH:{ticker}")
        require(any(r["action"] in {"tickerchangeto", "spacmerger"} and
                    abs((datetime.fromisoformat(effective)-datetime.fromisoformat(r["date"])).days) <= 2
                    for r in events), f"LICENSED_TRANSITION_EVENT_MISSING:{ticker}")
        require(any(r["cusip"] == predecessor for r in known), "OLD_UNIT_QUARTERLY_CUSIP_MISMATCH")
        if effective <= cutoff and public_day < cutoff:
            return {"state": COMMON, "historical_symbol": symbol, "historical_cusip": historical_cusip,
                    "class": "ORDINARY_OR_CLASS_A_COMMON", "marketplace_notice": {"source": url,
                    "public_day": public_day, "exchange_effective_day": effective,
                    "old_unit_cusip_verbatim": predecessor in notice, "current_common_cusip_verbatim": True},
                    "issuer_class_sources": [], "historical_venue": "Nasdaq", "normalized_effective_from": effective,
                    "temporal_scope": "exchange announcement before frozen cutoff",
                    "reason": "Listed common is a separate class from the historical unit seen in SEC 13F."}
        require(old_case is not None, f"TRANSITION_SAME_DAY_OR_NOT_IN_FORCE_WITHOUT_PREDECESSOR:{ticker}")
    symbol, historical_cusip, sec_key, effective = old_case
    old_identity = additions["SEC"][sec_key]
    require(historical_cusip in all_cusips and old_identity["source_document_date"] < cutoff and
            "error" not in old_identity and (sec_key == "UWMC" or "LFAC" in old_identity["bounded_context"]),
            f"PRE_TRANSITION_COMMON_SUPPORT_MISSING:{ticker}")
    next_event = {"source": url, "public_day": public_day, "exchange_effective_day": transition[-1],
                  "available_before_decision": public_day < cutoff} if transition else {
                   "source": additions["SEC"]["UWMC_POST"]["url"], "exchange_effective_day": "2021-01-22",
                   "available_before_decision": False}
    return {"state": COMMON, "historical_symbol": symbol, "historical_cusip": historical_cusip,
            "class": "ORDINARY_OR_CLASS_A_COMMON", "marketplace_notice": next_event,
            "issuer_class_sources": [old_identity], "historical_venue": "Nasdaq",
            "normalized_effective_from": effective,
            "temporal_scope": "predecessor common (not its unit) at scoring cutoff; later conversion listed for chronology",
            "reason": "Pre-cutoff issuer filing shows separate common line; the future ticker migration is not applied to the seat."}


def main():
    inputs = {key: fingerprint(path, digest) for key, (path, digest) in PINS.items()}
    wave35 = load(bound(inputs["wave35_receipt"]))
    for key in ("contract", "source_rights", "security_master", "eligibility"):
        inputs[key] = wave35["inputs"][key]
    contract = load(bound(inputs["contract"]))
    inputs["licensed_actions"] = contract["inputs"]["actions"]
    bound(inputs["source_rights"])
    local = ("classification_inputs.json", "PUBLIC_SEC_FILINGS.json", "PUBLIC_SOURCE_EXCERPTS.json", "OFFICIAL_ADDITIONS.json")
    inputs.update({name: fingerprint(HERE / name) for name in local})
    policy, sec_index, public, additions = [load(bound(inputs[k])) for k in local]
    original = [r for r in rows(bound(inputs["wave35_census"]))
                if r["sec_13f_unit_cusip_corroboration"] == "True" and r["known_reviewed_case"] == "False"]
    seat_keys = {(int(r["score_month"]), r["security_id"]) for r in original}
    ids = {row["security_id"] for row in original}
    perm = sorted(int(key.split(":")[-1]) for key in ids)
    require(len(ids) == 51 and len(original) == len(seat_keys) == 140, "WAVE35_CANDIDATES_CHANGED")
    require(set(policy["unit_symbol_by_frozen"]) | set(policy["official_common_transitions"]) | set(policy["older_common"])
            == {r["frozen_ticker"] for r in original}, "CLASSIFICATION_INPUTS_ID_COVERAGE_FAILURE")
    master = {r["security_id"]: r for r in rows(bound(inputs["security_master"])) if r["security_id"] in ids}
    native = pq.read_table(bound(inputs["eligibility"]),
                           filters=[("permaticker", "in", perm), ("score_month", "in", list(MONTHS))],
                           columns=["score_month", "security_id", "ticker_canonical", "eligible", "last_month_session",
                                    "exchange_reconstructed", "eligibility_asof_utc", "life_start_date",
                                    "last_trade_exit_date", "type_policy", "venue_evidence_basis"]).to_pylist()
    frozen = {(r["score_month"], r["security_id"]): r for r in native}
    require(len(frozen) == len(ids) * len(MONTHS), "FROZEN_CANDIDATE_GRID_INCOMPLETE")
    life = {r["permaticker"]: r for r in rows(bound(inputs["listing_life"])) if int(r["permaticker"]) in perm}
    venues, pairs, actions = defaultdict(list), defaultdict(list), defaultdict(list)
    for row in rows(bound(inputs["venue_intervals"])):
        if row["security_id"] in ids:
            venues[row["security_id"]].append(row)
    names = {r["ticker"] for r in master.values()}
    for row in rows(bound(inputs["paired_events"])):
        if row["ticker"] in names and "2019-01-01" <= row["date"] <= "2021-08-01":
            pairs[row["ticker"]].append(row)
    action_path = bound(inputs["licensed_actions"])
    action_cols = ["date", "action", "ticker", "contraticker", "permaticker", "contra_permaticker", "allowed_route"]
    for field in ("permaticker", "contra_permaticker"):
        for row in pq.read_table(action_path,
                                 filters=[(field, "in", perm), ("date", ">=", "2019-01-01"), ("date", "<=", "2021-08-01")],
                                 columns=action_cols).to_pylist():
            key = f"SHARADAR:{row[field]}"
            if row not in actions[key]:
                actions[key].append(row)
    receipts, sheets = [], []
    for row in sorted(original, key=lambda r: (r["score_month"], r["security_id"])):
        key, ticker = row["security_id"], row["frozen_ticker"]
        frozen_row = frozen[(int(row["score_month"]), key)]
        cutoff = row["decision_session"]
        require(frozen_row["eligible"] and frozen_row["ticker_canonical"] == ticker and
                frozen_row["last_month_session"] == cutoff and frozen_row["exchange_reconstructed"] == "NASDAQ",
                "FROZEN_MEMBERSHIP_CHANGED")
        known = []
        for block in row["sec_unit_rows"].split(" | "):
            cusip, quarter, name, description, status = block.split(":")
            asof, run = DATES[quarter]
            known.append({"cusip": cusip, "quarter": quarter, "issuer": name, "description": description,
                          "status": status, "coverage_day": asof, "run_date": run,
                          "run_date_before_cutoff": run < cutoff})
        if ticker in policy["unit_symbol_by_frozen"]:
            case = unit_class(policy["unit_symbol_by_frozen"][ticker], key, row, master[key], frozen_row,
                              public, additions, policy, known)
        else:
            case = common_class(row, master[key], actions[key], public, additions, policy, known)
        active_venues = [entry for entry in venues[key] if entry["start_date"] <= cutoff and
                         (not entry["end_date_inclusive"] or cutoff <= entry["end_date_inclusive"])]
        require(len(active_venues) == 1, "FROZEN_VENUE_INTERVAL_JOIN_AMBIGUOUS")
        receipt = {"security_id": key, "frozen_ticker": ticker, "score_month": row["score_month"],
                   "decision_session": cutoff, **case,
                   "frozen_member": frozen_row, "frozen_life": life[key.split(":")[-1]],
                   "frozen_security_master_cusips": master[key]["cusips"], "frozen_venue_interval": active_venues[0],
                   "sec_13f_observations": known, "source_disagreements": policy["known_metadata_conflicts"].get(ticker),
                   "legal_qualification_changes_adopted": 0}
        receipts.append(receipt)
        sheet = {k: receipt[k] for k in ("security_id", "frozen_ticker", "score_month", "decision_session", "state",
                                        "historical_symbol", "historical_cusip", "class", "historical_venue",
                                        "normalized_effective_from", "temporal_scope", "reason", "source_disagreements")}
        sheet["public_class_and_notice_links"] = " | ".join(
            [r.get("source", r.get("url", "")) for r in case["issuer_class_sources"]] +
            ([case["marketplace_notice"]["source"]] if case["marketplace_notice"] else []))
        sheets.append(sheet)
    groups = defaultdict(list)
    for row in receipts:
        groups[row["security_id"]].append(row)
    index = []
    for stable, group in sorted(groups.items()):
        first = group[0]
        index.append({"security_id": stable, "frozen_ticker": first["frozen_ticker"],
                      "statuses_in_chronological_order": " | ".join(f"{r['score_month']}:{r['state']}" for r in group),
                      "periods_and_evidence": len(group), "frozen_master_cusips": master[stable]["cusips"],
                      "native_events": len(actions[stable]), "paired_events": len(pairs[first["frozen_ticker"]]),
                      "observed_cutoff_cusips": " | ".join(sorted({r["historical_cusip"] for r in group if r["historical_cusip"]})),
                      "source_disagreements": policy["known_metadata_conflicts"].get(first["frozen_ticker"])})
    require(len(receipts) == 140 and len(index) == 51, "INCOMPLETE_OUTPUT")
    write_csv("SEAT_STATUS.csv", sheets)
    write_csv("SECURITY_STATUS.csv", index)
    out = {"status": "READ_ONLY_QUALIFICATION_EVIDENCE",
           "frozen_candidate_ids": len(index), "frozen_candidate_seats": len(receipts),
           "state_counts": dict(Counter(r["state"] for r in receipts)),
           "security_state_counts": dict(Counter(tuple(sorted({r["state"] for r in rs}))[0]
                                                 if len({r["state"] for r in rs}) == 1 else "MIXED_PERIOD_STATES"
                                                 for rs in groups.values())),
           "by_month": {str(m): dict(Counter(r["state"] for r in receipts if int(r["score_month"]) == m)) for m in MONTHS},
           "candidate_timeline": receipts,
           "licensed_actions_per_id": {key: sorted(value, key=lambda r: r["date"]) for key, value in actions.items()},
           "paired_events_per_ticker": dict(pairs),
           "inputs": inputs,
           "output_refs": [fingerprint(HERE / key) for key in ("SEAT_STATUS.csv", "SECURITY_STATUS.csv")],
           "frozen_source_or_official_report_written": False,
           "scope_note": "Eligibility evidence only. The parent will adjudicate exact CUSIP discrepancy, source latency and any formal exclusion. A quarterly 13F running date is not exact public time. Frozen activity and dated title are stronger than canonical ticker suffixes."}
    (HERE / "RESULT.json").write_text(json.dumps(out, indent=2, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
