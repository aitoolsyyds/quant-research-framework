"""Reopen 26 price-path gaps and distinguish delivery, venue and price evidence."""
from collections import Counter
import csv
from datetime import date, datetime
from decimal import Decimal
from hashlib import file_digest
import json
from pathlib import Path

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
S = HERE.parent
PRIOR = S / "wave21/moderator_readback_1559"
ACTION_LINE = S.parent / "execution/wave25/moderator_canonical_1615/CANONICAL_READBACK.json"
PINS = {
    "26_case_source": (PRIOR / "UNRESOLVED_SEATS.csv", "67a4c1bc7aadeb14fa93706210c4261b7a611f332c242b589707fde9d73657d7"),
    "mother_comparison": (PRIOR / "comparison.json", "135df209a0722cc951248e9bf05c5e131acd3b5c1e687371009855cbadfe7df7"),
    "controller_readback": (PRIOR / "MODERATOR_SAME_POOL_READBACK.json", "1d7dc00f342230134f25e4f4ce813f05c11a74b1d04b5d6c224785b7f681c779"),
    "parallel_03_checkpoint": (ACTION_LINE, "8996fa896e393a2be2c76b4e50308df384a8ac38b961bcd054e30b91c745854d"),
    "older_authorized_catalogue": (S / "wave14/review.json", "2028f37f188b126c18b7d40f2b0eb58977b1b2345da6a6b4681f6147d4314501"),
}
ENTRY = "CONTEMPORANEOUS_ENTRY_PRICE_AND_VOLUME_NEEDED"
EXIT = "CONTEMPORANEOUS_TERMINAL_PRICE_OR_PROCEEDS_NEEDED"
DAY_HEADERS = {
    "FINRA": ["Date", "Symbol", "ShortVolume", "ShortExemptVolume", "TotalVolume", "Market"],
    "NYSE": ["Date", "Symbol", "Short Exempt Volume", "Short Volume", "Total Volume", "Market"],
}
TARGET_DAYS = ("2021-01-04", "2021-02-01", "2021-03-01", "2021-04-01")


def expect(condition, issue):
    if not condition:
        raise ValueError(issue)


def file_ref(path, sha=None):
    path = Path(path)
    with path.open("rb") as stream:
        found = file_digest(stream, "sha256").hexdigest()
    expect(sha in (None, found), f"SOURCE_HASH_CHANGED:{path}")
    return {"path": str(path), "sha256": found, "bytes": path.stat().st_size}


def bound_path(ref):
    path = Path(ref["path"])
    actual = file_ref(path, ref["sha256"])
    expect(ref.get("bytes", actual["bytes"]) == actual["bytes"], f"SOURCE_SIZE_CHANGED:{path}")
    return path


def read(path):
    return json.loads(path.read_bytes())


def dump(filename, value):
    (HERE / filename).write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")


def quote_state(q):
    if q is None:
        return "NO_FROZEN_EXACT_OPEN_ROW"
    expect(q["open"] is not None and q["open"] > 0, "UNEXPECTED_QUOTE_VALUE")
    if q["zero_volume"] or q["volume"] in (0, None):
        return "NONPOSITIVE_FROZEN_DAILY_VOLUME"
    expect(q["field_issue_mask"] == 0, "UNEXPECTED_FIELD_ISSUE")
    return "POSITIVE_FROZEN_DAILY_OPEN"


def frozen_sources(source, before, approved):
    projects = source["input_refs"]
    keys = ("quotes", "eligibility", "calendar", "target_scan")
    bind = {key: projects[key] for key in keys}
    for ref in bind.values():
        bound_path(ref)
    ids = {int(row["security_id"].split(":")[1]) for row in before}
    needs = [("permaticker", "in", sorted(ids)), ("date", "in", list(map(date.fromisoformat, TARGET_DAYS)))]
    quotes = pq.read_table(bound_path(bind["quotes"]), filters=needs,
                           columns=["permaticker", "date", "ticker", "open", "high", "low", "close", "closeunadj",
                                    "volume", "zero_volume", "field_issue_mask", "lastupdated"],
                           use_threads=False, pre_buffer=False).to_pylist()
    grid = {(q["permaticker"], q["date"].isoformat()): {**q, "date": q["date"].isoformat(),
             "lastupdated": str(q["lastupdated"])} for q in quotes}
    expect(len(grid) == len(quotes), "DUPLICATE_FROZEN_QUOTE")
    elig = pq.read_table(bound_path(bind["eligibility"]), filters=[("permaticker", "in", sorted(ids)),
                         ("score_month", "in", [202012, 202101, 202102]), ("eligible", "==", True)],
                         columns=["permaticker", "security_id", "score_month", "exchange_reconstructed",
                                  "eligibility_asof_utc", "eligible", "category_snapshot"], use_threads=False).to_pylist()
    eligibility = {(str(r["score_month"]), r["security_id"]): r for r in elig}
    expect(len(elig) == len(eligibility), "DUPLICATE_FROZEN_ELIGIBILITY")
    raw = read(bound_path(bind["target_scan"]))
    targets = {(r["receipt"]["period_id"], r["receipt"]["factor_id"]): r["envelope"] for r in raw}
    local_master = approved["inputs"]["security_master"]
    master = {}
    with bound_path(local_master).open(encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream):
            if int(row["permaticker"]) in ids:
                master[row["permaticker"]] = {key: row[key] for key in
                     ("ticker", "name", "cusips", "exchange", "category", "firstpricedate", "lastpricedate", "relatedtickers")}
    expect(len(master) == len(ids), "SECURITY_MASTER_SCOPE_MISMATCH")
    bind["security_master"] = local_master
    return grid, eligibility, targets, master, bind


def catalogue_proof(approved, identities):
    m = approved["inputs"]
    keys = ("kibot_prices", "kibot_case_prices", "archive_aliases", "archive_objects")
    refs = {name: m[name] for name in keys}
    aliases = {f["symbol"] for f in identities.values()} | {
        "REVBU", "LVOXU", "DCOM1", "BDGE", "INAQU1", "MCACU1", "AMCIU1", "TMTSU1",
    }
    notes, raw_rows = {}, {}
    for key in ("kibot_prices", "kibot_case_prices"):
        path = bound_path(refs[key])
        total, matches = 0, []
        for line in path.open(encoding="utf-8"):
            if not line.strip():
                continue
            total += 1
            record = json.loads(line)
            if (record.get("symbol") or record.get("ticker")) not in aliases:
                continue
            matches.append({field: record[field] for field in ("symbol", "adjustment_mode", "status", "license_status")
                            if field in record})
            if record.get("status") != "downloaded":
                continue
            symbol, mode = record["symbol"], record["adjustment_mode"]
            expect(record["license_status"] == "vendor_license_internal_use_archive_no_redistribution"
                   and Path(record["path"]).resolve() == (path.parent / f"raw/kibot/{mode}/{symbol}.csv").resolve(),
                   "ARCHIVED_PRICE_SCOPE_CONFLICT")
            price_ref = file_ref(record["path"], record["sha256"])
            with bound_path(price_ref).open(newline="") as stream:
                raw = [(datetime.strptime(row[0], "%m/%d/%Y").date().isoformat(), row[1:])
                       for row in csv.reader(stream)]
            raw_rows[(symbol, mode)] = {"ref":price_ref, "daily_dates_in_scope": {day: cols for day, cols in raw
                         if "2020-12-29" <= day <= "2021-04-08"}, "total_rows":len(raw)}
    # The approved dedup catalog contains paths only. Verify candidate archive filenames exactly.
        notes[key] = {"records": total, "matches": matches}
    for key, col in (("archive_aliases", "local_path"), ("archive_objects", "canonical_local_path")):
        path = bound_path(refs[key])
        total, matches = 0, set()
        with path.open(encoding="utf-8", newline="") as stream:
            for row in csv.DictReader(stream):
                total += 1
                stem = Path(row[col]).stem
                if stem in aliases:
                    matches.add(stem)
        notes[key] = {"records": total, "matching_basename_stems": sorted(matches)}
    return notes, raw_rows, refs


def public_sources():
    path, retry_path = (HERE / name for name in ("public_capture.json", "nyse_retry.json"))
    public, retried = read(path), read(retry_path)
    merged = {(row["family"], row["facility"], row["date"]): row for row in public["volumes"]}
    for row in retried["volumes"]:
        key = row["family"], row["facility"], row["date"]
        if row["validated_data_file"]:
            expect(key in merged and not merged[key]["validated_data_file"], "RETRY_SOURCE_UNEXPECTED")
            merged[key] = row
    known = [row for row in merged.values() if row["validated_data_file"]]
    expect(Counter(row["family"] for row in known) == {"FINRA":8,"NYSE":20}, "PUBLIC_NUMERIC_DAILY_SCOPE_CHANGED")
    expect(all(row["status"] == 200 and row["header"] == DAY_HEADERS[row["family"]]
               and row["same_date_data_rows"] > 0 for row in known), "DAILY_TAPE_REPORT_SCHEMA_CHANGED")
    expect(all(not values for row in public["directories"] for values in row["matching_target_date_links"].values()),
           "SAMPLE_DATE_APPEARED_REVIEW_REQUIRED")
    return known, public, {"public_first_collection": file_ref(path), "nyse_exact_failed_urls_retried":file_ref(retry_path)}


def daily_matches(public, symbol, day):
    hits = []
    for row in public:
        match = row["rows"].get(symbol)
        if row["date"] != day.replace("-", "") or match is None:
            continue
        parts = match["raw_row"].split("|")
        expect(parts[0] == row["date"] and parts[1] == symbol and int(parts[4]) == match["total_volume_given_file_scope"]
               and int(parts[4]) > 0, "DAILY_VOLUME_ROW_HASH_OR_FIELDS_CHANGED")
        hits.append({"facility": row["facility"], "url": row["url"], **match})
    return hits


def verify_labels_and_rank(original, records, membership, targets):
    markets = {}
    common = {}
    for month, ref in original["selected_label_refs"].items():
        path = bound_path(ref)
        with path.open(encoding="utf-8", newline="") as stream:
            markets[month] = {row["security_id"]: row for row in csv.DictReader(stream) if row["horizon_id"] == "1m"}
        for factor in ("Mom12m", "AssetGrowth"):
            tgt = targets[month, factor]["target"]
            expect(len(tgt["positions"]) == 10 and tgt["earliest_execution_at"][:10]
                   == original["periods"][list(original["selected_label_refs"]).index(month)]["from"][:10],
                   "02_TOP_TEN_OR_CLOCK_CHANGED")
            common[month, factor] = {row["security_id"] for row in tgt["positions"]}
    for row in records:
        month, key = row["score_month"], row["security_id"]
        label = markets[month][key]
        expect(membership[month,key]["security_id"] == key and membership[month,key]["eligible"],
               "02_FROZEN_ELIGIBILITY_KEY_CHANGED")
        expect(label["label_status"] == row["frozen_label_status"] and
               datetime.fromisoformat(label["expected_entry_at"]) == datetime.fromisoformat(row["entry_at"])
               and datetime.fromisoformat(label["expected_exit_at"]) == datetime.fromisoformat(row["exit_at"]),
               "FROZEN_LABEL_OR_HORIZON_CHANGED")
        row["direct_02_target_memberships"] = [name for name in ("Mom12m", "AssetGrowth") if key in common[month,name]]
    return markets


def main():
    pins = {name: file_ref(path, sha) for name, (path, sha) in PINS.items()}
    source = read(bound_path(pins["mother_comparison"]))
    moderator = read(bound_path(pins["controller_readback"]))
    other_lane = read(bound_path(pins["parallel_03_checkpoint"]))
    earlier = read(bound_path(pins["older_authorized_catalogue"]))
    expect(moderator["unknown_seats"] == 68 and moderator["formal_same_pool_return"] is None
           and other_lane["unknown_research_slots"] == 62 and other_lane["formal_same_pool_added"] == 0,
           "CONTROLLER_BASELINE_CHANGED")
    with bound_path(pins["26_case_source"]).open(encoding="utf-8", newline="") as stream:
        all_ = list(csv.DictReader(stream))
    records = [dict(row) for row in all_ if row["first_blocking_proof"] in (ENTRY, EXIT)]
    expect(len(all_) == 68 and Counter(r["first_blocking_proof"] for r in records) == {ENTRY:17,EXIT:9},
           "DELEGATED_CASE_SET_CHANGED")
    identities = read(HERE / "identities.json")
    grid, eligibility, targets, master, data_inputs = frozen_sources(source, records, earlier)
    verify_labels_and_rank(source, records, eligibility, targets)
    notes, kibot, approved_refs = catalogue_proof(earlier, identities)
    public, captured, public_refs = public_sources()
    index_ = {r["symbol"]:r for r in captured["catalogue_pages"]}
    cases, clock_keys = [], set()
    for row in records:
        sid = row["security_id"].split(":")[1]
        timing = "entry" if row["first_blocking_proof"] == ENTRY else "exit"
        day = row[timing+"_at"][:10]
        id_ = identities[sid]
        ticker = id_["symbol"]
        expect(id_["cusip"] in master[sid]["cusips"].split(), "SOURCE_CUSIP_NOT_BOUND_TO_PERMANENT_SECURITY")
        original = {key: grid.get((int(sid), row[key+"_at"][:10])) for key in ("entry", "exit")}
        for endpoint, quote in original.items():
            expect(quote_state(quote) == row[endpoint+"_proof"], "ORIGINAL_FROZEN_BOUNDARY_STATUS_CHANGED")
        remaining = next((q for candidate in TARGET_DAYS if candidate > day
                          and (q:=grid.get((int(sid), candidate))) and quote_state(q)=="POSITIVE_FROZEN_DAILY_OPEN"), None)
        hits = daily_matches(public, ticker, day)
        note = None
        if id_.get("no_market_from", "9999") <= day:
            state = "OFFICIAL_ORIGINAL_ISSUE_SUSPENDED"
            note = id_["market_note"]
        elif id_["venue"] == "OTC_PINK":
            state = "OTC_VENUE_CONFLICT_AND_NO_EXACT_OPEN"
            note = "Historical OTC Pink evidence conflicts with conditional Nasdaq eligibility. Security retained in official frozen denominator."
        else:
            state = "NO_SAME_SESSION_OFFICIAL_OPEN_PRICE_AND_QUANTITY"
        clock_keys.add((sid, day))
        cases.append({
            **row, "audited_side":timing, "requested_open_at":row[timing+"_at"],
            "actual_2021_symbol":ticker, "historical_cusip":id_["cusip"], "security_class":id_["class"],
            "venue_evidence":id_["venue"], "membership_was_frozen_nasdaq":eligibility[row["score_month"],row["security_id"]],
            "identity_sources":id_["sources"], "frozen_master":master[sid], "case_state":state, "scope_note":note,
            "frozen_quotes": original, "later_dated_positive_daily_proxy_if_any":remaining,
            "issuer_reported_same_day_close": (id_.get("source_reported_close")
                        if id_.get("source_reported_close",{}).get("date")==day else None),
            "same_day_ticker_only_aggregate_rows":hits,
            "known_reused_symbol_rows_for_other_security":hits if state=="OFFICIAL_ORIGINAL_ISSUE_SUSPENDED"
                          and id_.get("other_same_symbol_after") else [],
            "source_report_scope_absence_is_not_zero_trade":not bool(hits),
            "catalogue":index_[ticker],
            "existing_kibot_target_daily_rows":{mode: rec["daily_dates_in_scope"].get(day)
                              for (symbol, mode), rec in kibot.items() if symbol == ticker},
            "eligible_open_price":None, "eligible_open_executable_size":None,
            "original_required_slot_resolved":False, "new_formal_return":None,
        })
    expect(len(cases)==26 and len(clock_keys)==21
           and Counter(row["case_state"] for row in cases)=={
                "OFFICIAL_ORIGINAL_ISSUE_SUSPENDED":8, "OTC_VENUE_CONFLICT_AND_NO_EXACT_OPEN":6,
                "NO_SAME_SESSION_OFFICIAL_OPEN_PRICE_AND_QUANTITY":12}, "UNEXPECTED_OUTCOME_REVIEW_REQUIRED")
    expect(all(not row["direct_02_target_memberships"] for row in cases), "CASE_INTERSECTS_ORIGINAL_TOP_TEN")
    reuse = [row for row in cases if row["known_reused_symbol_rows_for_other_security"]]
    expect(len(reuse)==1 and reuse[0]["security_id"]=="SHARADAR:197133"
           and len(reuse[0]["known_reused_symbol_rows_for_other_security"])==6,
           "DCOM_REUSED_SYMBOL_EVIDENCE_CHANGED")
    tmts = [r for (symbol, _),r in kibot.items() if symbol=="TMTSU"]
    expect(len(tmts)==3 and len({r["ref"]["sha256"] for r in tmts})==1
           and all(not r["existing_kibot_target_daily_rows"].get("raw")
                   for r in cases if r["actual_2021_symbol"]=="TMTSU"), "TMTSU_LOCAL_DAILY_SCOPE_CHANGED")
    tmts_daily = kibot["TMTSU", "raw"]["daily_dates_in_scope"]
    proxy_checks = []
    for boundary in ("2021-03-01", "2021-04-01"):
        prior_day = max(day for day in tmts_daily if day < boundary)
        next_day = min(day for day in tmts_daily if day > boundary)
        indication = grid[634220, boundary]
        expect(Decimal(str(indication["open"])) == Decimal(tmts_daily[prior_day][3])
               and indication["zero_volume"] and boundary not in tmts_daily, "TMTSU_PRIOR_CLOSE_MATCH_CHANGED")
        proxy_checks.append({"security_id":"SHARADAR:634220","open_boundary_date":boundary,
                             "frozen_daily_open":str(indication["open"]),"frozen_volume":indication["volume"],
                             "kibot_same_day_present":False,"previous_kibot_day":prior_day,
                             "previous_kibot_close":tmts_daily[prior_day][3],"next_kibot_day":next_day,
                             "next_kibot_open":tmts_daily[next_day][0]})
    unit_close = identities["634042"]["source_reported_close"]
    unit_frozen = grid[634042, "2021-03-01"]
    expect(Decimal(str(unit_frozen["open"])) == Decimal(unit_close["nominal_usd"])
           and unit_frozen["zero_volume"], "VINCU_ISSUER_CLOSE_MATCH_CHANGED")
    proxy_checks.append({"security_id":"SHARADAR:634042","open_boundary_date":"2021-03-01",
                         "frozen_daily_open":str(unit_frozen["open"]),"frozen_volume":unit_frozen["volume"],
                         "issuer_nominal_close":unit_close["nominal_usd"],"source_time_class":"close"})
    quote_desired = [
        {"symbols":["ICCH"],"date":"2021-02-01","cusips":["44931Q104"],"linked_frozen_seats":2,
         "route":"one primary Nasdaq/UTP qualifying opening record can address both missing endpoints"},
        {"symbols":["HVBC"],"date":"2021-01-04","cusips":["40441H105"],"linked_frozen_seats":1,
         "route":"continuous primary Nasdaq common and opposite endpoint already observed"},
        {"symbols":["VINCU","TMTSU"],"date":"2021-03-01","cusips":["92731L205","84677L208"],"linked_frozen_seats":4,
         "route":"paired entry/exit endpoints on one date. Need authentic historical unit, plus separate common-stock eligibility decision."},
        {"symbols":["CRSAU"],"date":"2021-01-04 / 2021-04-01","cusips":["22564L204"],"linked_frozen_seats":2,
         "route":"paired market-data request under historical unit, not LVOXU. Separate common-stock eligibility decision."},
        {"symbols":["PAICU"],"date":"2021-02-01 / 2021-03-01","cusips":["716421201"],"linked_frozen_seats":3,
         "route":"sparse unit needs source timeline over more than one date. On January 4 a CNMS aggregate exists; need the earlier historical unit, not REVBU."},
    ]
    result = {
        "status":"ISSUES_NO_AUTHORITATIVE_EXECUTABLE_OPEN",
        "source_original_unknown":68,"parallel_followup_research_unknown":62,
        "mother_denominators":[row["frozen_mother_n"] for row in source["periods"]],
        "project_scope":{"cases":26,"entry":17,"exit":9,"unique_security_date":len(clock_keys),
                         "unique_security_id":len(master),"unworked_company_action_cases":42},
        "public_daily_checks":{"finra_files":8,"nyse_files":20,
                              "nasdaq_alternate_http_pages_unusable":12,"public_emitted_itch_exact_sample_days":0},
        "frozen_02_membership_keys_checked":len(cases),"targets_intersected":0,
        "resolved_formal_gaps":0,"resolved_research_price_gaps":0,"new_opening_records":0,
        "isolated_new_03_runs":0,"isolated_new_04_reports":0,"formal_mother_return":None,
        "cases":cases,"trusted_artifacts":{**pins,**data_inputs,**approved_refs,**public_refs},
        "selected_frozen_labels":source["selected_label_refs"],"local_price_catalogue":notes,
        "raw_kibot_daily_coverage":[{"ticker":a,"mode":b,**r} for (a,b),r in kibot.items()],
        "verified_close_or_other_date_proxy_conflicts":proxy_checks,
        "desired_next_exact_open_records":quote_desired,
        "public_records_boundary":"Daily reports can show reported volume for a facility subset. Absence cannot establish all-market nontrading. Filing close, later or unlicensed date prices do not meet open/size.",
    }
    dump("review.json",result)
    flat_fields = ("score_month","security_id","membership_ticker","actual_2021_symbol","historical_cusip",
                   "security_class","audited_side","requested_open_at","entry_proof","exit_proof","case_state",
                   "same_day_ticker_only_aggregate_rows","identity_sources","eligible_open_price",
                   "eligible_open_executable_size","original_required_slot_resolved")
    with (HERE/"quote_case_matrix.csv").open("w",encoding="utf-8",newline="") as stream:
        writer=csv.DictWriter(stream,fieldnames=flat_fields,extrasaction="ignore")
        writer.writeheader()
        for row in cases:
            writer.writerow({**row,"same_day_ticker_only_aggregate_rows":len(row["same_day_ticker_only_aggregate_rows"]),
                             "identity_sources":" ".join(row["identity_sources"])})
    print(json.dumps({"cases":len(cases),"dates":len(clock_keys),"states":dict(Counter(r["case_state"] for r in cases)),
                      "usable_daily_files":len(public),"strict_decreases_in_unresolved":0}))


if __name__=="__main__":
    main()
