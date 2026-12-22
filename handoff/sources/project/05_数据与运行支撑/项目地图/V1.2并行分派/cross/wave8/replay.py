"""Replay six historical security-class cases against the actual 01 clock."""
import argparse
from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
from xml.etree import ElementTree

import numpy as np

OUT = Path(__file__).resolve().parent
RAW = OUT / "raw"
PREV = OUT.parent / "wave7"
V6 = OUT.parent / "wave6"
SPEC = spec_from_file_location("wave7_qualification", PREV / "replay_history_201701.py")
prior = module_from_spec(SPEC)
SPEC.loader.exec_module(prior)
frozen_tools = prior.shared
unavailable = prior.NOT_AVAILABLE

# Native, CIK, historical CUSIP, SEC 13F class, observable instrument, ratio, contemporaneous SIC.
CASES = {
    "ASML": (189471, "0000937966", "N07059210", "N Y REGISTRY SHS", "NEW_YORK_REGISTERED_ORDINARY_SHARE", None, "3559"),
    "CHKP": (189623, "0001015922", "M22465104", "ORD", "DIRECT_ORDINARY_SHARE", None, "7372"),
    "SINA": (188895, "0001094005", "G81477104", "ORD", "DIRECT_ORDINARY_SHARE", None, "7372"),
    "BIDU": (190868, "0001329099", "056752108", "SPON ADR REP A", "AMERICAN_DEPOSITARY_SHARE", "10 ADS per 1 Class A ordinary share", "7370"),
    "JD": (166727, "0001549802", "47215P106", "SPON ADR CL A", "AMERICAN_DEPOSITARY_SHARE", "1 ADS per 2 Class A ordinary shares", "5990"),
    "WB": (166889, "0001595761", "948596101", "SPONSORED ADR", "AMERICAN_DEPOSITARY_SHARE", "1 ADS per 1 Class A ordinary share", "7370"),
}
ISSUER_IDENTITIES = {
    "ASML": "ASML HOLDING N V",
    "CHKP": "CHECK POINT SOFTWARE TECH LT",
    "SINA": "SINA CORP",
    "BIDU": "BAIDU INC",
    "JD": "JD COM INC",
    "WB": "WEIBO CORP",
}
CLASS_PATTERNS = {
    "ASML": (r"Ordinary Shares The NASDAQ Stock Market LLC",
             r"New York share register, held by JP Morgan Chase Bank",
             r"shares listed on NASDAQ are registered with J\.P\. Morgan, our New York Transfer Agent"),
    "CHKP": (r"Ordinary shares, NIS 0\.01 nominal value NASDAQ Global Select Market",
             r"publicly on the NASDAQ Global Select Market under the symbol .CHKP"),
    "SINA": (r"Ordinary Shares, \$0\.133 par value The NASDAQ Stock Market LLC",
             r"ordinary shares have been quoted on the NASDAQ Global Select Market .*?under the symbol .SINA"),
    "BIDU": (r"ten American depositary shares representing one Class A ordinary share",
             r"Class A ordinary shares, par value .{0,240}Not for trading, but only in connection with the listing on The NASDAQ"),
    "JD": (r"one American depositary share representing two Class A ordinary shares",
           r"Class A ordinary shares, par value .{0,240}Not for trading, but only in connection with the listing on The NASDAQ"),
    "WB": (r"American depositary shares, each representing one Class A ordinary shares",
           r"Class A ordinary Shares, par value .{0,240}Not for trading, but only in connection with the listing on The NASDAQ"),
}


def load_archive():
    archive = {}
    for label in ("submissions", "headers", "filings", "identity", "exhibits"):
        receipt_path = OUT / f"{label}_receipt.json"
        manifest = prior.read(OUT / f"{label}_manifest.json")
        receipts = prior.read(receipt_path)
        assert receipts.keys() == manifest.keys() and not receipts.keys() & archive.keys()
        for name, item in receipts.items():
            assert item["status"] == 200 and item["url"] == manifest[name], name
            actual = frozen_tools.record(RAW / name)
            assert (actual["bytes"], actual["sha256"]) == (item["bytes"], item["sha256"]), name
        archive.update(receipts)
    return archive


def locators(body, patterns):
    out = []
    for pattern in patterns:
        match = re.search(pattern, body, re.I)
        assert match, pattern
        out.append({"regex": pattern, "start_character": match.start(),
                    "end_character_exclusive": match.end()})
    return out


def test_clock(phase, identifier, acceptance, filed_date, archive_times, cutoffs):
    conservative = max(datetime.fromisoformat(acceptance),
                       datetime.combine(date.fromisoformat(filed_date), time.max, prior.NY))
    received = max(archive_times)
    constraint = {
        "published_at": prior.utc(conservative), "available_at": prior.utc(conservative),
        "effective_at": prior.utc(conservative), "ingested_at": received,
        "document_id": identifier, "revision": 1,
    }
    checks = {}
    boundaries = {**cutoffs, "before_public_bound": prior.utc(conservative - timedelta(microseconds=1)),
                  "at_public_bound": prior.utc(conservative), "at_observed_archive": received}
    for name, cutoff in boundaries.items():
        checks[name] = {}
        for mode in ("historical_research", "replay"):
            try:
                checks[name][mode] = phase.visible_version([{"id": identifier, "data": constraint}], cutoff, mode)
            except phase.p1.Rejection as error:
                assert str(error) == unavailable
                checks[name][mode] = unavailable
    for cutoff in cutoffs:
        assert checks[cutoff] == {"historical_research": identifier, "replay": unavailable}
    assert checks["before_public_bound"] == {"historical_research": unavailable, "replay": unavailable}
    assert checks["at_public_bound"] == {"historical_research": identifier, "replay": unavailable}
    assert checks["at_observed_archive"] == {"historical_research": identifier, "replay": identifier}
    return {"accepted_at": acceptance, "filing_date": filed_date, "inputs": constraint, "outcomes": checks}


def edgar_clock(cik, archival_url):
    source = f"CIK{cik}.json"
    packet = prior.read(RAW / source)
    assert packet["cik"] == cik
    accession_compact = archival_url.split("/")[-2]
    filings = packet["filings"]["recent"]
    index, = (i for i, acc in enumerate(filings["accessionNumber"]) if acc.replace("-", "") == accession_compact)
    return {field: filings[field][index] for field in (
        "accessionNumber", "filingDate", "acceptanceDateTime", "form", "reportDate", "primaryDocument")}


def common_identity(archive, cutoffs, phase):
    index = prior.text_for(RAW / "q3_13f_index.htm")
    accession, file_date, time_text = re.search(
        r"SEC Accession No\. (\S+) Filing Date (\d{4}-\d{2}-\d{2}) Accepted (\d{4}-\d{2}-\d{2} \d\d:\d\d:\d\d)",
        index).groups()
    assert accession == "0000895421-16-000768"
    assert "Period of Report 2016-09-30" in index
    assert "INFORMATION TABLE 14143422" in index
    assert archive["q3_13f.xml"]["bytes"] == 14_143_422
    accepted = prior.utc(datetime.fromisoformat(time_text).replace(tzinfo=prior.NY))
    clock = test_clock(phase, accession, accepted, file_date,
                       [archive[name]["observed_at"] for name in ("q3_13f.xml", "q3_13f_index.htm")], cutoffs)
    target = {row[2] for row in CASES.values()}
    matched = {}
    ordinal = 0
    for _, element in ElementTree.iterparse(RAW / "q3_13f.xml", events=("end",)):
        if not element.tag.endswith("}infoTable"):
            continue
        ordinal += 1
        row = {child.tag.rsplit("}", 1)[1]: child.text for child in element}
        cusip = row["cusip"]
        if cusip in target and not row.get("putCall"):
            matched.setdefault(cusip, []).append({"one_based_infoTable_ordinal": ordinal,
                                                   "issuer": row["nameOfIssuer"], "class": row["titleOfClass"]})
        element.clear()
    assert set(matched) == target and ordinal > 10000
    return {"accession": accession, "index": archive["q3_13f_index.htm"],
            "xml": archive["q3_13f.xml"], "01": clock, "rows": matched,
            "xml_records_scanned": ordinal}


def issuer_readback(ticker, cik, sic, archive, phase, cutoffs):
    key = ticker.lower()
    annual, header = f"{key}_annual.htm", f"{key}_annual_header.sgml"
    recent, recent_index = f"{key}_latest.htm", f"{key}_latest_index.htm"
    recent_role = f"{key}_latest_release.htm" if ticker != "CHKP" else recent
    annual_body = prior.text_for(RAW / annual)
    header_body = prior.text_for(RAW / header)
    filing = edgar_clock(cik, archive[annual]["url"])
    latest = edgar_clock(cik, archive[recent]["url"])
    assert filing["form"] == "20-F" and filing["reportDate"] == "2015-12-31"
    assert latest["form"] == "6-K" and latest["filingDate"] > filing["filingDate"]
    assert filing["accessionNumber"] in header_body
    assert archive[header]["url"].endswith(filing["accessionNumber"] + ".txt")
    header_sic = locators(header_body, (
        rf"CENTRAL INDEX KEY:\s*{cik}",
        rf"STANDARD INDUSTRIAL CLASSIFICATION:\s*[^\[]+\[{sic}\]",
    ))
    header_clock, = re.findall(r"<ACCEPTANCE-DATETIME>(\d{14})", header_body)
    assert datetime.strptime(header_clock, "%Y%m%d%H%M%S").replace(tzinfo=prior.NY) == datetime.fromisoformat(filing["acceptanceDateTime"])
    index = prior.text_for(RAW / recent_index)
    accession, file_day, accepted_et = re.search(
        r"SEC Accession No\. (\S+) Filing Date (\d{4}-\d{2}-\d{2}) Accepted (\d{4}-\d{2}-\d{2} \d\d:\d\d:\d\d)",
        index).groups()
    assert (accession, file_day) == (latest["accessionNumber"], latest["filingDate"])
    assert datetime.fromisoformat(accepted_et).replace(tzinfo=prior.NY) == datetime.fromisoformat(latest["acceptanceDateTime"])
    assert archive[recent_role]["url"].split("/")[-1] in index
    ticker_match = rf"NASDAQ under the symbol {ticker}" if ticker == "ASML" else rf"NASDAQ\s*:\s*{ticker}\b"
    role_pattern = (ticker_match, r"ten ADSs represent one Class A ordinary share") if ticker == "BIDU" else (ticker_match,)
    return {
        "annual": {"filing": filing, "body": archive[annual], "header": archive[header],
                   "class_locators": locators(annual_body, CLASS_PATTERNS[ticker]),
                   "header_cik_sic_locators": header_sic,
                   "01": test_clock(phase, filing["accessionNumber"], filing["acceptanceDateTime"], filing["filingDate"],
                                    [archive[name]["observed_at"] for name in (annual, header)], cutoffs)},
        "closest_6k": {"filing": latest, "body": archive[recent], "index": archive[recent_index],
                       "class_continuity_document": archive[recent_role],
                       "exchange_ticker_locators": locators(prior.text_for(RAW / recent_role), role_pattern),
                       "01": test_clock(phase, latest["accessionNumber"], latest["acceptanceDateTime"], latest["filingDate"],
                                        [archive[name]["observed_at"] for name in {recent, recent_index, recent_role}], cutoffs)},
    }


def report():
    archive = load_archive()
    previous = frozen_tools.tracked(PREV / "RESULT.json")
    known = previous["coverage"]
    used = {n for group in known["historical_roster_candidates"].values() for n in group}
    used |= set(known["retained_unknown_in_scope"]) | {119247}
    assert not used & {case[0] for case in CASES.values()}
    v6_report = frozen_tools.tracked(V6 / "RESULT.json")
    v6_gaps = prior.read(frozen_tools.verify(next(
        pin for pin in v6_report["deliverables"] if Path(pin["path"]).name == "unresolved_members.json")))
    old = {item["native"]: item for item in v6_gaps["members"]}
    members = frozen_tools.tracked(frozen_tools.D88 / "delivery_manifest.json")["members"]
    snap = prior.read(frozen_tools.verify(members["run_v1/premath_snapshot.json"]))
    node = v6_gaps["node"]
    index, = (i for i, row in enumerate(snap["node_order"]) if row["node"] == node)
    roster = frozen_tools.raster_row(frozen_tools.verify(members["run_v1/premath_rosters.npz"]), index)
    assert len(roster["native"]) == len(set(roster["native"])) == 21052
    census = frozen_tools.census(roster["state"])
    assert census == known["strict_baseline"] == {"EXCLUDED":18478,"ELIGIBLE":2340,"UNKNOWN":234}
    strict = prior.read(frozen_tools.verify(members["run_v1/strict_same_provider_201801.json"]))
    target, = (r for r in strict["rows"] if r["security_id"] == "SHARADAR:109765"
               and r["source_id"].endswith(":MeanRankRevGrowth"))
    assert target["raw_value"] is None and target["value_status"] == "HELD"
    cutoffs = {"roster": node["known_at_model"], "financial": node["asof_at"],
               "frozen_signal": target["signal_available_at"]}
    base = frozen_tools.BOARD
    phase_path = base / "research/real_handoff.py"
    contract_path = base.parent / "V1.2_P1共用测试包_1.0.0/verify.py"
    for path in (phase_path, contract_path, PREV / "replay_history_201701.py",
                 PREV / "fetch_public.py", V6 / "patch_history_node.py"):
        frozen_tools.INPUTS[str(path)] = frozen_tools.record(path)
    phase = prior.load_module("true_01", phase_path)

    recovery = frozen_tools.D88.parent / "D_资格节点边界与压缩预算修复_v65/real_roster_recovery_v2/index.json"
    sources = frozen_tools.tracked(recovery)["source_locator_pins"]
    binding = frozen_tools.tracked(frozen_tools.HANDOFF / "reference_pool_CHNR_qualification_materialized_v4/QUALIFICATION_BINDING.json")
    rule = prior.load_module("frozen_predicate", frozen_tools.verify(binding["payload"]["original_rules"]["predicate"]))
    issues = {}
    for filename, key in (("exchange_chain_issues.json","venue_issues"), ("sic_chain_issues.json","sic_issues")):
        issues[key] = {r["ticker"] for r in prior.read(frozen_tools.verify(sources[filename]))}
    master = frozen_tools.verify(sources["security_master_native.csv"])
    ids = [case[0] for case in CASES.values()]
    chosen_lines = {old[n]["source_rows"]["master_line"]["physical_line"] for n in ids}
    read_master = frozen_tools.selected_csv(master, chosen_lines, ("ticker","permaticker","category","isdelisted",
                                                                    "lastpricedate","cusips","current_company_cik_candidate"))
    identity = common_identity(archive, cutoffs, phase)
    results = {}
    for ticker, (native, cik, cusip, sec_class, kind, ratio, sic) in CASES.items():
        i, = np.flatnonzero(roster["native"] == native)
        row = old[native]
        assert row["ticker"] == ticker and row["reason"] == "UNKNOWN_FOREIGN_CERTIFICATE_TYPE"
        assert (roster["state"][i], roster["reason"][i]) == (2, 4)
        assert all(locator["physical_line"] == roster[key][i] for key, locator in row["source_rows"].items())
        m = read_master[int(roster["master_line"][i])]
        assert m["permaticker"] == str(native) and cik == m["current_company_cik_candidate"]
        assert cusip in m["cusips"].split()
        assert row["source_rows"]["sic_line"]["observed"]["sic_code"] == sic
        matched = identity["rows"][cusip]
        assert all(item["issuer"] == ISSUER_IDENTITIES[ticker] and item["class"] == sec_class for item in matched)
        visible = issuer_readback(ticker, cik, sic, archive, phase, cutoffs)
        day = node["date_key"]
        baseline = prior.classify_rule(m, row, rule, date_key=day, **issues)
        assert baseline["reason"] == "UNKNOWN_FOREIGN_CERTIFICATE_TYPE"
        ads = kind == "AMERICAN_DEPOSITARY_SHARE"
        recoded = {**m, "category": "American Depositary Share" if ads else "Foreign Direct Common Stock"}
        projected = prior.classify_rule(recoded, row, rule, date_key=day, **issues)
        assert projected["reason"] == ("EXCLUDED_NONCOMMON_CATEGORY" if ads else "ELIGIBLE_VENDOR_RECONSTRUCTION")
        required_accessions = [visible["annual"]["filing"]["accessionNumber"],
                               identity["accession"], visible["closest_6k"]["filing"]["accessionNumber"]]
        results[ticker] = {
            "native": f"SHARADAR:{native}", "cik_link": cik, "historical_us_cusip": cusip,
            "historical_exchange": "NASDAQ", "public_instrument_class": kind, "historical_ads_ratio": ratio,
            "historical_sec_sic": sic, "frozen": row, "public_only_rule_diagnostic": projected["reason"],
            "strict_state": "UNKNOWN_HELD", "actual_2017_project_intake_at": None,
            "issuer_sources": visible, "cusip_bridge": matched,
            "minimum_additional_2017_intake_evidence": {
                "lookup_keys": {"native": f"SHARADAR:{native}", "cusip": cusip,
                                "source_accessions": required_accessions, "cutoff": cutoffs["roster"]},
                "required_fields": ["immutable accession or version id", "source raw SHA-256 or independently chained content hash",
                                    "actual project received/ingested_at with timezone", "security identity binding",
                                    "if archive receipt alone is inadequate, the original feed or dissemination timestamp"],
                "retest": "Extract a dated project intake or frozen feed receipt for the exact supporting version(s) or an authenticated contemporaneous equivalent. Join by accession and CUSIP/native id, assert received by roster close, and rerun 01 replay. Hold without that receipt.",
            },
        }
    counts = dict(Counter(r["public_only_rule_diagnostic"] for r in results.values()))
    assert counts == {"ELIGIBLE_VENDOR_RECONSTRUCTION":3,"EXCLUDED_NONCOMMON_CATEGORY":3}
    return {
        "status": "PASS_SIX_PUBLIC_CLASSIFICATIONS_STRICT_HELD", "node": node,
        "cutoffs": cutoffs, "original_strict_census": census, "native_axis_keys_checked": 21052,
        "frozen_factor": {k: target[k] for k in ("security_id", "period_id", "value_status", "reason", "raw_value")},
        "public_only_diagnostics": counts, "strict_membership_changes": 0, "strict_usable_added": 0, "formal_credit": 0,
        "clock_basis": "Historical public test uses end of SEC filing date ET or later SEC acceptance. First public minute unknown. Replay uses actual archive receipt and preserves the 2017 project intake field as null. Archive clock does not represent contemporaneous intake.",
        "source_table": identity, "cases": results, "local_frozen_and_code_inputs": list(frozen_tools.INPUTS.values()),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    output = OUT / "historical_class_clock.json"
    result = report()
    if args.verify:
        assert result == prior.read(output)
    else:
        frozen_tools.save(output, result)
    print("PASS 6 exact CUSIP/native joins; 3 ordinary, 3 ADS; 13 clocked SEC records; 0 strict closures; factor HELD")
