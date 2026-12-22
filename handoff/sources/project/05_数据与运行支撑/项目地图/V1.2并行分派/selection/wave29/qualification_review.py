"""Verify the frozen Cross26 pool and generate a separate research-only eligibility review."""
import csv
import gzip
import hashlib
import json
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from zipfile import ZipFile

import numpy as np

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
DISPATCH = HERE.parents[1]
RESEARCH = ROOT / "因子研究与量化选股"
C136 = RESEARCH / "中控/新中控接手_2026-12-01/C136全日资格4024日采用索引_v1.json"
REQUEST = RESEARCH / "Goal接手推进_2026-12-03/cross26_remaining_years_preparation_v1/2016/bucket_00/REQUEST.json"
MODERATOR = DISPATCH / "cross26/wave9/MODERATOR_REFERENCE_POOL_READBACK.json"
ORIGINAL = DISPATCH / "cross26/wave9/NATIVE_RESULT.json"
SEC_ARCHIVE = RESEARCH / "研究数据/云端归档_2026-11-30/staging_raw/submissions.zip"
EVIDENCE = HERE / "public_evidence.json"
ANCHORS = {
    C136: "0f951c8fc67124b1dd9e6b8717ee7d645c7856f46c58b2d8577e2e659fe61bfd",
    REQUEST: "91b3cb2e8f7cb858791d717159066fb4b3ae1d94fb8f558f17e03972a5683e52",
    MODERATOR: "d2da255efbfbdeb03ea2524df1b00b96cf372509ac6fec69e1b7ea99741714b6",
    ORIGINAL: "fa29cad1e1b88df83e8da2a2636370126f66fa71960dbd4c87612d1ddf304e5e",
}
LOCATORS = {
    "master_line": "security_master_native.csv",
    "life_line": "listing_life_boundaries.csv",
    "exchange_line": "exchange_intervals_vendor_reconstruction.csv",
    "sic_line": "sic_intervals_vendor_reconstruction.csv",
}
MISSING = {
    "UNKNOWN_FOREIGN_CERTIFICATE_TYPE": "Dated prospectus, SEC cover, depositary agreement or exchange instrument master identifying the exact listed common/ordinary share, ADS/ADR, or other class by issuer and CUSIP/ISIN. For eligibility also bind the Nasdaq/listing/SIC history to that class.",
    "UNKNOWN_HISTORICAL_SIC_REIT_SCREEN": "Contemporaneous SIC/proxy record and its effective interval, or an independently decisive exclusion by security class. Current SIC or an unlabeled later backcast does not close the historical conflict.",
    "UNKNOWN_COMMON_BEFORE_EXPLICIT_UNIT_SEPARATION": "Effective Nasdaq trading activation for independently tradeable common, exact common versus unit/rights/warrants CUSIPs and the matching frozen event. An anticipated date or a generic listed event is insufficient.",
    "UNKNOWN_EXCHANGE_CHAIN_CONFLICT": "Same-CUSIP contemporaneous exchange registration and venue activation/end interval, with replacement, suspension, OTC transition and overlapping symbols separately bounded.",
}
EXCLUSION = {
    "CANDIDATE_EXCLUDED_ADS": "UNKNOWN_FOREIGN_CERTIFICATE_TYPE",
    "CANDIDATE_EXCLUDED_NONCOMMON_PARTNER_UNIT": "UNKNOWN_HISTORICAL_SIC_REIT_SCREEN",
    "CANDIDATE_EXCLUDED_NYSE": "UNKNOWN_EXCHANGE_CHAIN_CONFLICT",
}
ELIGIBILITY = {
    "CANDIDATE_ELIGIBLE_COMMON": "UNKNOWN_FOREIGN_CERTIFICATE_TYPE",
    "CANDIDATE_ELIGIBLE_HISTORICAL_SIC": "UNKNOWN_HISTORICAL_SIC_REIT_SCREEN",
    "CANDIDATE_ELIGIBLE_SEPARATE_COMMON": "UNKNOWN_COMMON_BEFORE_EXPLICIT_UNIT_SEPARATION",
}
CLOCK_MISSING = "Actual historical market/provider availability and original project receipt of this exact artifact/hash before cutoff."


def require(condition, message):
    if not condition:
        raise ValueError(message)


def load(path):
    return json.loads(Path(path).read_text())


def pin(path):
    path = Path(path)
    with path.open("rb") as file:
        sha = hashlib.file_digest(file, "sha256").hexdigest()
    return {"path": str(path.relative_to(ROOT)), "bytes": path.stat().st_size, "sha256": sha}


def checked(ref):
    path = Path(ref["path"])
    actual = pin(path)
    require(all(actual[key] == ref[key] for key in ("bytes", "sha256")), f"PIN_CHANGED:{path}")
    return path


def parse_clock(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def locate_rows(path):
    rows = {}
    with path.open(newline="", encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)
        next_line = 2
        for row in reader:
            rows[next_line] = row
            next_line = reader.line_num + 1
    return rows


def calendar_index(rows):
    indexed = {item["period_id"]: item for item in rows}
    require(len(indexed) == len(rows), "CALENDAR_DUPLICATES")
    return indexed


def matched_rows(c136, row, column, native, sources):
    lines = {"master_line": int(c136["master_line"][column])}
    lines.update({key: int(c136[key][row, column]) for key in LOCATORS if key != "master_line"})
    records = {key: sources[key].get(line) for key, line in lines.items()}
    for key, record in records.items():
        if lines[key] >= 2:
            require(record is not None, f"UNMAPPED_LOCATOR:{key}:{lines[key]}")
            found = record.get("permaticker") or record.get("security_id", "").removeprefix("SHARADAR:")
            require(int(found) == native, f"LOCATOR_CROSS_ID:{key}:{lines[key]}:{native}")
    require(records["master_line"] is not None, f"MISSING_MASTER:{native}")
    return lines, records


def bind_filing(archive, case):
    member = f"CIK{case['cik']:010d}.json"
    payload = archive.read(member)
    decoded = json.loads(payload)
    require(int(decoded["cik"]) == case["cik"], f"CIK_MISMATCH:{member}")
    filings = decoded["filings"]["recent"]
    hits = [i for i, item in enumerate(filings["accessionNumber"]) if item == case["accession"]]
    require(len(hits) == 1, f"FILING_NOT_UNIQUE:{case['accession']}")
    i = hits[0]
    for local, supplied in (("primaryDocument", "document"), ("acceptanceDateTime", "acceptance"), ("form", "form")):
        require(filings[local][i] == case[supplied], f"FILING_{local}_CHANGED:{case['accession']}")
    return {"member": member, "member_bytes": len(payload), "member_sha256": hashlib.sha256(payload).hexdigest(),
            "filing_date": filings["filingDate"][i]}


def candidate(case, native, day, clock, reason, records):
    master = records["master_line"]
    if not case.get("cusip") or (native != case["native"] or
                                str(case["cik"]).zfill(10) != master["current_company_cik_candidate"] or
                                case["cusip"] not in master["cusips"].split()):
        return "REJECT_IDENTITY"
    if len(master["cusips"].split()) > 1 and case.get("class_cusip_proof", {}).get("cusip") != case["cusip"]:
        return "REJECT_EXACT_COMMON_SECURITY_PROOF"
    if parse_clock(case["acceptance"]) > parse_clock(clock):
        return "REJECT_AFTER_CLOSE"
    venue = records["exchange_line"]
    life = records["life_line"]
    sic = records["sic_line"]
    if not venue or not life or not (venue["start_date"] <= day <= (venue["end_date_inclusive"] or "9999")):
        return "REJECT_VENUE_INTERVAL"
    if venue["exchange"] != case["venue"]:
        return "REJECT_VENUE_MISMATCH"
    if life["last_trade_exit_dates"] and day > life["last_trade_exit_dates"].split("|")[-1]:
        return "REJECT_AFTER_LAST_TRADE"
    result = case["result"]
    if reason != (ELIGIBILITY | EXCLUSION).get(result):
        return "REJECT_REASON"
    if result in ELIGIBILITY:
        if not sic or not sic["sic_code"] or int(float(sic["sic_code"])) == 6798:
            return "REJECT_SIC"
        if "sic" in case and int(float(sic["sic_code"])) != int(case["sic"]):
            return "REJECT_SIC_CONFLICT"
        if result == "CANDIDATE_ELIGIBLE_SEPARATE_COMMON":
            if not case.get("separation_effective") or day < case["separation_effective"]:
                return "REJECT_BEFORE_PROVEN_SEPARATION"
            if not case.get("continuity"):
                return "REJECT_EXACT_COMMON_SECURITY_PROOF"
    return result


def read_native_output(original, sessions, expected_pool):
    output_keys, ranks = set(), {}
    counts = defaultdict(Counter)
    for ref in original["files"]:
        path = checked(ref)
        with gzip.open(path, "rt") as file:
            if path.name.startswith("ranks"):
                for key, value in json.load(file).items():
                    if key in ranks:
                        require(value == ranks[key], f"RANK_NODE_CONFLICT:{key}")
                    ranks[key] = value
                continue
            for line in file:
                item = json.loads(line)
                key = tuple(item[name] for name in ("period", "native", "source_id", "variant_key", "component"))
                require(key not in output_keys and item["period"] in sessions, f"OUTPUT_KEY_DRIFT:{key}")
                require(item["state"] == "HELD" and item["raw"] is item["exact"] is None and
                        item["actual_available_at"] is item["actual_published_at"] is None and
                        item["reasons"] and all(reason.startswith("INCOMPLETE_OR_UNRESOLVED_REFERENCE_POOL:")
                                                for reason in item["reasons"]), f"OUTPUT_STATE_DRIFT:{key}")
                require(parse_clock(item["latest_input_at"]) <= parse_clock(item["signal_at"]), f"LATE_MODEL_INPUT:{key}")
                output_keys.add(key)
                counts[item["period"]][item["state"]] += 1
    for day in sessions:
        require(counts[day] == sessions[day]["status_counts"], f"NATIVE_DAILY_TOTAL_DRIFT:{day}")
    reviewed_targets = 0
    for key, record in ranks.items():
        day = key.rsplit("|", 1)[-1]
        qual = record["qualification_source"]
        expected = expected_pool(day)
        require(qual == {k: expected[k] for k in ("eligible", "excluded", "unknown", "locator", "own_asof")} and
                record["qualified_reference_n"] == expected["eligible"] and
                any(reason.startswith("INCOMPLETE_OR_UNRESOLVED_REFERENCE_POOL:")
                    for reason in record["held_reasons"]), f"INVALID_RANK_READBACK:{key}")
        reviewed_targets += day in sessions
    return len(output_keys), reviewed_targets, len(ranks)


def write_csv(name, rows):
    require(bool(rows), f"NO_ROWS:{name}")
    with (HERE / name).open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def write_json(name, value):
    (HERE / name).write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def main():
    input_pins = {}
    for path, sha in ANCHORS.items():
        item = pin(path)
        require(item["sha256"] == sha, f"ANCHOR_CHANGED:{path}")
        input_pins[path.name] = item
    frozen = load(C136)["years"]["2016"]
    for key in ("array", "index", "commit", "root_verification"):
        input_pins[f"c136_{key}"] = pin(checked(frozen[key]))
    policy = load(frozen["index"]["path"])
    require(policy["actual_available_at"] is policy["actual_published_at"] is None and
            policy["strict_known_at_proven"] is False, "C136_PIT_CLAIM_CHANGED")
    sources = {}
    for name, ref in policy["source_locator_pins"].items():
        input_pins[name] = pin(checked(ref))
    for key, name in LOCATORS.items():
        sources[key] = locate_rows(ROOT / input_pins[name]["path"])
    request = load(REQUEST)["input"]
    for key in ("reference_mask", "output_mask", "node_proofs", "calendar"):
        input_pins[key] = pin(checked(request[key]))
    binding = load(REQUEST.with_name("INPUT_BINDING.json"))
    calendar_path = checked(binding["source_calendar_original"])
    input_pins["licensed_calendar"] = pin(calendar_path)
    input_pins["input_binding"] = pin(REQUEST.with_name("INPUT_BINDING.json"))
    with gzip.open(calendar_path, "rt") as file:
        native_calendar = list(csv.DictReader(file))
    moderator = load(MODERATOR)
    sessions = moderator["sessions"]
    official = load(EVIDENCE)
    cases = {case["native"]: case for case in official["cases"]}
    require(len(cases) == len(official["cases"]), "REPEATED_CANDIDATE_ID")
    input_pins["public_evidence"] = pin(EVIDENCE)
    with ZipFile(SEC_ARCHIVE) as archive:
        filings = {native: bind_filing(archive, case) for native, case in cases.items()}
        negative = official["held_negative"]["124633"]
        filings[124633] = bind_filing(archive, negative | {"cik": 1634447, "form": "8-K", "document": "s103045_8k.htm"})
    input_pins["sec_archive_members_only"] = {
        "path": str(SEC_ARCHIVE.relative_to(ROOT)),
        "container_bytes": SEC_ARCHIVE.stat().st_size,
        "members": {str(native): value for native, value in filings.items()},
    }
    proofs = load(request["node_proofs"]["path"])
    require(proofs["actual_available_at"] is proofs["actual_published_at"] is None, "CROSS26_PIT_CLAIM_CHANGED")
    nodes = {node["period"]: node for node in proofs["nodes"]}
    calendar = calendar_index(load(request["calendar"]["path"])["calendar"])
    with np.load(frozen["array"]["path"], allow_pickle=False) as data:
        qualification = {key: data[key] for key in ("native", "date", "state", "reason", *LOCATORS)}
    with np.load(request["reference_mask"]["path"], allow_pickle=False) as data:
        reference = {key: data[key] for key in ("native", "dates", "state")}
    require(np.array_equal(qualification["native"], reference["native"]) and
            len(set(map(int, reference["native"]))) == 21052, "REFERENCE_NATIVE_AXIS_DRIFT")
    c136_dates = list(qualification["date"])
    ref_dates = list(reference["dates"])
    seat_rows, by_native, by_reason, daily = [], defaultdict(list), defaultdict(list), {}
    candidate_review = defaultdict(list)
    samples = {}
    names = {value: key.lower() for key, value in policy["state_codes"].items()}
    require(names == {0: "excluded", 1: "eligible", 2: "unknown"}, "UNKNOWN_STATE_CODE_DRIFT")
    require(sorted(sessions) == c136_dates[63:79], "TARGET_DATE_SCOPE_DRIFT")
    licensed_dates = {r["session_date"]: r for r in native_calendar
                      if "2016-04-06" <= r["session_date"] <= "2016-04-27"}
    require(list(licensed_dates) == sorted(sessions), "LICENSED_CALENDAR_DRIFT")
    for day, session in sorted(sessions.items()):
        row = c136_dates.index(day)
        original = qualification["state"][row]
        require(np.array_equal(original, reference["state"][ref_dates.index(day)]), f"POOL_ROW_DRIFT:{day}")
        node = nodes[day]
        clock = calendar[day]["close_at"]
        require(parse_clock(clock) == parse_clock(licensed_dates[day]["close"]), f"LICENSED_CLOSE_DRIFT:{day}")
        locator = f"C136_DECISION_ROW:{frozen['array']['sha256']}:{row}"
        require(node["row"] == row and node["locator"] == session["source_row"] == locator and
                node["source_array"]["sha256"] == frozen["array"]["sha256"] and
                node["source_index"]["sha256"] == frozen["index"]["sha256"] and
                node["known_at"] == node["asof_at"] == session["qualification_clock"] == clock, f"ROW_PROOF_DRIFT:{day}")
        counts = {name: int(np.count_nonzero(original == value)) for value, name in names.items()}
        require(all(session[key] == value for key, value in counts.items()) and sum(counts.values()) == 21052,
                f"FROZEN_COUNT_MISMATCH:{day}")
        daily[day] = counts | {"locator": locator, "own_asof": clock}
        reason_codes = {int(code): reason for reason, code in policy["reason_codes_by_decision_date"][day].items()}
        overlay_counts = Counter()
        for column in np.flatnonzero(original == 2):
            native = int(qualification["native"][column])
            lines, records = matched_rows(qualification, row, column, native, sources)
            master = records["master_line"]
            reason = reason_codes[int(qualification["reason"][row, column])]
            require(reason in MISSING, f"UNCLASSIFIED_C136_REASON:{reason}")
            entry = {"date": day, "security_id": f"SHARADAR:{native}", "c136_column": int(column),
                     "frozen_state": "UNKNOWN", "c136_reason": reason, "c136_reason_code": int(qualification["reason"][row, column]),
                     "c136_row": row, "qualification_clock": clock, "snapshot_ticker": master["ticker"],
                     "snapshot_category": master["category"], **lines,
                     "vendor_venue": (records["exchange_line"] or {}).get("exchange", ""),
                     "vendor_sic": (records["sic_line"] or {}).get("sic_code", ""),
                     "candidate": "PENDING_EVIDENCE", "historical_ticker": "", "historical_cusip": "",
                     "sec_accepted_at": "", "actual_project_receipt_at": "", "support_url": ""}
            if native in cases:
                case = cases[native]
                require(master["ticker"] == case["frozen_ticker"], f"MASTER_LABEL_DRIFT:{native}")
                outcome = candidate(case, native, day, clock, reason, records)
                require(outcome == case["result"], f"CANDIDATE_REJECTED:{native}:{day}:{outcome}")
                candidate_review[native].append(day)
                samples.setdefault(native, (case, native, day, clock, reason, records))
                entry.update(candidate=outcome, historical_ticker=case["historical_ticker"],
                             historical_cusip=case["cusip"], sec_accepted_at=case["acceptance"], support_url=case["public_detail"])
                overlay_counts["eligible" if outcome in ELIGIBILITY else "excluded"] += 1
            elif str(native) in official["held_negative"]:
                negative = official["held_negative"][str(native)]
                entry.update(candidate=negative["status"], historical_ticker=negative["historical_ticker"])
            seat_rows.append(entry)
            by_native[native].append(entry)
            by_reason[reason].append(entry)
        daily[day].update(research_candidate_eligible=overlay_counts["eligible"],
                          research_candidate_excluded=overlay_counts["excluded"],
                          research_still_missing=counts["unknown"] - sum(overlay_counts.values()),
                          frozen_unknown_unchanged=counts["unknown"])

    negative_tests = {}
    case, native, day, clock, reason, records = samples[124302]
    mutations = {
        "same_issuer_warrant_cusip": (case | {"cusip": "82811P200"}, native, day, clock, reason, records),
        "no_cusip_symbol_only": (case | {"cusip": ""}, native, day, clock, reason, records),
        "wrong_permanent_id": (case, 124377, day, clock, reason, records),
        "before_separation": (case | {"separation_effective": "2016-04-20"}, native, day, clock, reason, records),
        "after_close_same_date": (case, native, "2016-04-14", calendar["2016-04-14"]["close_at"], reason, records),
    }
    expected = ["REJECT_EXACT_COMMON_SECURITY_PROOF", "REJECT_IDENTITY", "REJECT_IDENTITY",
                "REJECT_BEFORE_PROVEN_SEPARATION", "REJECT_AFTER_CLOSE"]
    for (name, args), value in zip(mutations.items(), expected, strict=True):
        result = candidate(*args)
        require(result == value, f"NEGATIVE_CONTROL_FAILED:{name}:{result}")
        negative_tests[name] = result
    require(qualification["state"][c136_dates.index("2016-04-14"),
                                  list(map(int, qualification["native"])).index(124302)] == 0, "PRE_SEPARATION_CONTROL_DRIFT")
    require(set(cases) == set(candidate_review), "CANDIDATE_WITHOUT_FROZEN_UNKNOWN_SLOT")
    require(candidate_review[124302] == ["2016-04-15", "2016-04-18", "2016-04-19"], "SRAQ_EXACT_SCOPE_DRIFT")
    require({len({r["c136_reason"] for r in group}) for group in by_native.values()} == {1}, "MULTI_REASON_REVIEW_NEEDED")
    require(len({(r["date"], r["security_id"]) for r in seat_rows}) == len(seat_rows), "DUPLICATE_SEAT")
    counts_by_reason = {
        reason: {"seat_days": len(group), "unique_ids": len({r["security_id"] for r in group}),
                 "research_candidates": sum(r["candidate"] in ELIGIBILITY or r["candidate"] in EXCLUSION for r in group),
                 "closure_evidence": MISSING[reason]}
        for reason, group in sorted(by_reason.items())
    }
    orig = load(ORIGINAL)
    def expected_pool(day):
        if day in daily:
            return daily[day]
        row_index = c136_dates.index(day)
        row = qualification["state"][row_index]
        require(np.array_equal(row, reference["state"][ref_dates.index(day)]), f"LOOKBACK_POOL_ROW_DRIFT:{day}")
        locator = f"C136_DECISION_ROW:{frozen['array']['sha256']}:{row_index}"
        require(nodes[day]["locator"] == locator and nodes[day]["asof_at"] == calendar[day]["close_at"],
                f"LOOKBACK_PROOF_DRIFT:{day}")
        return {name: int(np.count_nonzero(row == code)) for code, name in names.items()} | {
            "locator": locator, "own_asof": calendar[day]["close_at"]}
    outputs, rank_nodes, all_rank_nodes = read_native_output(orig, sessions, expected_pool)
    require(outputs == moderator["held_outputs_unique"] == 16042 and
            all_rank_nodes == moderator["audited_rank_nodes"] == 831 and rank_nodes == 736 and
            orig["formal_credit"] == moderator["release_finite_scores"] == 0, "ORIGINAL_TOTAL_DRIFT")
    for item in orig["files"]:
        input_pins[Path(item["path"]).name] = pin(checked(item))
    require(len(seat_rows) == 3827 and len(by_native) == 243, "UNEXPECTED_ORIGINAL_UNKNOWN_COVERAGE")
    after = {str(path.relative_to(ROOT)): pin(path)["sha256"] for path in ANCHORS}
    require(after == {str(path.relative_to(ROOT)): sha for path, sha in ANCHORS.items()}, "FROZEN_INPUT_CHANGED_DURING_RUN")
    dedup = []
    for native, group in sorted(by_native.items()):
        first = group[0]
        reason = first["c136_reason"]
        specific = official["held_negative"].get(str(native))
        dedup.append({"security_id": first["security_id"], "snapshot_ticker": first["snapshot_ticker"],
                      "snapshot_category": first["snapshot_category"], "c136_reason": reason, "seat_days": len(group),
                      "unknown_dates": " ".join(row["date"] for row in group),
                      "research_candidate_dates": " ".join(candidate_review.get(native, [])),
                      "candidate_state": first["candidate"],
                      "next_needed": (specific["need"] if specific else
                                      CLOCK_MISSING if native in cases else MISSING[reason] + " " + CLOCK_MISSING)})
    write_csv("unknown_seat_days.csv", seat_rows)
    write_csv("unknown_by_security.csv", dedup)
    candidate_days = sum(map(len, candidate_review.values()))
    write_json("reconciliation.json", {
        "window": [min(sessions), max(sessions)], "sessions": len(sessions), "frozen_native_axis": 21052,
        "frozen_unknown_seat_days": len(seat_rows), "frozen_unknown_unique_ids": len(by_native),
        "by_reason": counts_by_reason, "daily": daily,
        "research_candidate_ids": len(candidate_review), "research_candidate_seat_days": candidate_days,
        "research_candidate_eligible_seat_days": sum(d["research_candidate_eligible"] for d in daily.values()),
        "research_candidate_excluded_seat_days": sum(d["research_candidate_excluded"] for d in daily.values()),
        "research_unadjudicated_ids": len(by_native) - len(candidate_review),
        "research_unadjudicated_seat_days": len(seat_rows) - candidate_days,
        "public_candidates": [case | {"dates": candidate_review[case["native"]], "accepted_archive": filings[case["native"]],
                                       "actual_market_available_at": None, "actual_project_receipt_at": None}
                              for case in official["cases"]],
        "negative_controls": negative_tests, "case_still_unresolved": official["held_negative"],
        "original_native_readback": {"held": outputs, "rank_nodes_in_window": rank_nodes, "all_rank_nodes": all_rank_nodes,
                                    "finite_scores": 0, "formal_credit": 0},
        "exact_original_actual_receipt": None, "inputs": input_pins,
    })
    print(f"PASS {len(sessions)} sessions, {len(seat_rows)} frozen unknown seat-days, {len(by_native)} unique IDs, "
          f"{len(cases)} research file-backed candidates/{candidate_days} seat-days. "
          f"{outputs} original HELD, {all_rank_nodes} ranks ({rank_nodes} in target), 0 finite.")


if __name__ == "__main__":
    main()
