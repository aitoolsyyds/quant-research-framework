"""Offline evidence replay for eight previously unresolved D88 members."""
import argparse
from datetime import date, datetime, time, timedelta, timezone
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
import subprocess
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import numpy as np

OUT = Path(__file__).resolve().parent
OLD = OUT.parent / "wave6"
NY = ZoneInfo("America/New_York")
NOT_AVAILABLE = "EVIDENCE_UNAVAILABLE"
EXCLUSION = "EXCLUDED_COMMON_NOT_SEPARATELY_TRADABLE_AT_CUTOFF"

# Cases use accession-specific evidence and the security identifiers in the frozen master.
# Numbers before the arrow in frozen source rows remain part of the output.
CASES = {
    124377: ("BLVD", "BLVDU", "10157Q102", "2015-11-12", "blvd_separation.htm", "blvd_cusip.htm"),
    124266: ("MIII", "MIIIU", "55378T104", "2016-08-29", "miii_separation.htm", "miii_cusip_prior.xml"),
    124633: ("JSYNC", "JSYNU", "47632B102", "2016-04-25", "jsyn_separation_8k.htm", "jsyn_cusip.htm"),
    124317: ("MACQ", "MACQU", "55304A104", "2016-11-14", "macq_q3.htm", "macq_sep23.htm"),
}
# Filings where the clock is read from the SEC submissions table for that issuer.
EDGAR = {
    "blvd_separation.htm": ("0001649173", "0001104659-15-077872"),
    "miii_separation.htm": ("0001652362", "0001144204-16-121049"),
    "jsyn_separation_8k.htm": ("0001634447", "0001615774-16-005063"),
    "jsyn_cusip.htm": ("0001634447", "0000921895-16-003692"),
    "macq_q3.htm": ("0001653558", "0001615774-16-008314"),
    "macq_sep23.htm": ("0001653558", "0001493152-16-013546"),
    "gsht_prospectus.htm": ("0001682745", "0001047469-17-000181"),
    "gsht_ipo.htm": ("0001682745", "0001104659-17-003086"),
    "gsht_jan19.htm": ("0001682745", "0001104659-17-003086"),
    "gsht_jan26.htm": ("0001682745", "0001104659-17-004045"),
    "gsht_jan23_13g_1.htm": ("0001682745", "0000902664-17-000354"),
    "gsht_jan23_13g_2.htm": ("0001682745", "0001193125-17-015319"),
    "gsht_jan23_13g_3.htm": ("0001682745", "0000902664-17-000352"),
    "gsht_jan24_13g.htm": ("0001682745", "0000950142-17-000145"),
    "gsht_sep8k_late.htm": ("0001682745", "0001104659-17-014051"),
    "dspg_q3_header.sgml": ("0000915778", "0001437749-16-041581"),
    "iep_q3_header.sgml": ("0000813762", "0000813762-16-000095"),
    "iep_jan23_header.sgml": ("0000813762", "0001193125-17-015448"),
    "dspg_feb02_header.sgml": ("0000915778", "0001437749-17-001496"),
    "iep_q3.htm": ("0000813762", "0000813762-16-000095"),
    "jsyn_jan_13g.txt": ("0001634447", "0001076809-17-000004"),
    "miii_cusip_late.htm": ("0001652362", "0000902664-17-001229"),
    "macq_cusip_late.htm": ("0001653558", "0001615774-17-000806"),
    "macq_actual_late.htm": ("0001653558", "0001615774-18-002122"),
}
FILING_INDEX = {
    "blvd_cusip.htm": "blvd_cusip_index.htm",
    "miii_cusip_prior.xml": "miii_cusip_prior_index.htm",
    "dspg_cusip.htm": "dspg_cusip_index.htm",
    "iep_cusip.xml": "iep_cusip_index.htm",
    "sgbk_cusip.htm": "sgbk_cusip_index.htm",
}
PATTERNS = {
    "blvd_separation.htm": (r"commencing November 12, 2015", r"Class A common stock", r"BLVDU", r"BLVDW"),
    "blvd_cusip.htm": (r"Class A Common Stock", r"10157Q102"),
    "miii_separation.htm": (r"commencing on August 29, 2016", r"MIIIU", r"under the symbols .MIII. and .MIIIW"),
    "miii_cusip_prior.xml": (r"<nameOfIssuer>\s*M III ACQUISITION CORP\s*</nameOfIssuer>\s*"
                            r"<titleOfClass>COM</titleOfClass>\s*<cusip>55378T104</cusip>",),
    "jsyn_separation_8k.htm": (r"on or about April 25, 2016", r"JSYNU", r"JSYNC", r"NASDAQ Capital Market"),
    "jsyn_cusip.htm": (r"Jensyn Acquisition Corp", r"Common Stock", r"47632B102"),
    "macq_q3.htm": (r"on or about November 14, 2016", r"MACQU", r"MACQW", r"NASDAQ Capital Market"),
    "macq_sep23.htm": (r"M I Acquisitions", r"Common Stock", r"55304A104"),
    "gsht_prospectus.htm": (r"52nd day", r"Deutsche Bank Securities", r"issuing a press release",
                            r'Units: "GSHTU" Class A Common Stock: "GSHT"'),
    "gsht_ipo.htm": (r"GSHTU.*?beginning January 13, 2017",),
    "gsht_jan19.htm": (r"consummated its initial public offering", r"Each Unit consists of one share of Class A common stock"),
    "gsht_jan26.htm": (r"over-allotment option", r"Each Unit consists of one share of Class A common stock"),
    "gsht_jan23_13g_1.htm": (r"Class A Common Stock have no CUSIP number", r"units.*?382867208"),
    "gsht_jan23_13g_2.htm": (r"Class A Common Stock has no CUSIP number", r"units.*?382867208"),
    "gsht_jan23_13g_3.htm": (r"382867208",),
    "gsht_jan24_13g.htm": (r"Class A Common Stock has no CUSIP number", r"units.*?382867208"),
    "gsht_sep8k_late.htm": (r"March 6, 2017", r"GSHTU", r"GSHTW"),
    "gsht_cusip_late.xml": (r"<nameOfIssuer>GORES HOLDINGS II INC</nameOfIssuer>\s*"
                           r"<titleOfClass>COM CL A</titleOfClass>\s*<cusip>382867109</cusip>",),
    "dspg_q3_header.sgml": (r"CENTRAL INDEX KEY:\s*0000915778", r"STANDARD INDUSTRIAL CLASSIFICATION:\s*[^\[]+\[3674\]"),
    "dspg_cusip.htm": (r"DSP Group, Inc.", r"23332B\s*10\s*6"),
    "iep_q3_header.sgml": (r"CENTRAL INDEX KEY:\s*0000813762", r"STANDARD INDUSTRIAL CLASSIFICATION:\s*[^\[]+\[3714\]"),
    "iep_q3.htm": (r"Limited partners: Depositary units",),
    "iep_jan23_header.sgml": (r"CENTRAL INDEX KEY:\s*0000813762", r"STANDARD INDUSTRIAL CLASSIFICATION:\s*[^\[]+\[3714\]"),
    "dspg_feb02_header.sgml": (r"CENTRAL INDEX KEY:\s*0000915778", r"STANDARD INDUSTRIAL CLASSIFICATION:\s*[^\[]+\[3674\]"),
    "iep_cusip.xml": (r"<nameOfIssuer>\s*ICAHN ENTERPRISES LP DEPOSITARY\s*</nameOfIssuer>\s*"
                      r"<titleOfClass>UNIT</titleOfClass>\s*<cusip>451100101</cusip>",),
    "sgbk_cusip.htm": (r"Stonegate Bank.{0,55}SGBK.{0,55}861811107",),
    "sgbk_fed_2016q2.pdf": (r"As of June 30, 2016", r"STONEGATE BK\s+276\s+3339046\s+POMPANO BEACH, FL\s+SNM"),
    "sgbk_fed_2016q3.pdf": (r"As of September 30, 2016", r"STONEGATE BK\s+247\s+3339046\s+POMPANO BEACH, FL\s+SNM"),
    "sgbk_bank_status_late.htm": (r"chartered and commenced operations on March 7, 2005, as a state chartered commercial bank",),
    "macq_actual_late.htm": (r"began separate trading on Nasdaq on November 14, 2016",),
}


def load_module(name, path):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


shared = load_module("wave6_frozen_helpers", OLD / "patch_history_node.py")
BOARD = shared.BOARD
D88 = shared.D88
HANDOFF = shared.HANDOFF


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def utc(value):
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def text_for(path):
    if path.suffix == ".pdf":
        return subprocess.check_output(["pdftotext", "-layout", str(path), "-"], text=True)
    text = path.read_text(encoding="utf-8", errors="replace")
    if path.suffix == ".htm":
        parser = shared.ExtractText()
        parser.feed(text)
        text = " ".join(parser.fragments)
    return re.sub(r"\s+", " ", text)


def load_receipts():
    result = {}
    for batch in ("submissions", "sources", "followup", "prefix", "closure", "bank", "anchor"):
        manifest = read(OUT / f"{batch}_manifest.json")
        observed = read(OUT / f"{batch}_receipt.json")
        assert set(observed) == set(manifest) and not (observed.keys() & result.keys())
        assert all(item["url"] == manifest[name] for name, item in observed.items())
        result.update(observed)
    for name, receipt in result.items():
        assert receipt["status"] == 200, (name, receipt)
        actual = shared.record(OUT / "raw" / name)
        assert (actual["bytes"], actual["sha256"]) == (receipt["bytes"], receipt["sha256"]), name
    return result


def sec_clock(name, receipts):
    if name in EDGAR:
        cik, expected = EDGAR[name]
        source = f"CIK{cik}.json"
        records = read(OUT / "raw" / source)["filings"]["recent"]
        i = records["accessionNumber"].index(expected)
        assert expected.replace("-", "") in receipts[name]["url"], name
        return expected, records["filingDate"][i], records["acceptanceDateTime"][i], source
    if name in FILING_INDEX:
        source = FILING_INDEX[name]
        assert source in receipts
        normalized = text_for(OUT / "raw" / source)
        accession, filed, accepted = re.search(
            r"SEC Accession No. (\S+) Filing Date (\d{4}-\d{2}-\d{2}) Accepted (\d{4}-\d{2}-\d{2} \d\d:\d\d:\d\d)",
            normalized).groups()
        assert accession.replace("-", "") in receipts[name]["url"]
        return accession, filed, utc(datetime.fromisoformat(accepted).replace(tzinfo=NY)), source
    return None, None, None, None


def collect_sources(receipts, cutoffs, phase):
    docs = {}
    for name, patterns in PATTERNS.items():
        raw = OUT / "raw" / name
        body = text_for(raw)
        offsets = []
        for pattern in patterns:
            match = re.search(pattern, body, re.I)
            assert match, (name, pattern)
            offsets.append({"pattern": pattern, "start_character": match.start(),
                            "end_character_exclusive": match.end()})
        accession, filed, accepted, clock_source = sec_clock(name, receipts)
        record = {**receipts[name], "path": str(raw), "locators": offsets, "accession": accession,
                  "sec_filing_date": filed, "sec_accepted_at": accepted, "clock_source": clock_source,
                  "01": {"status": "NO_VERIFIED_SEC_FILING_CLOCK"}}
        if accepted:
            accepted_date = datetime.fromisoformat(accepted)
            if raw.suffix == ".sgml":
                header_clock, = re.findall(r"<ACCEPTANCE-DATETIME>(\d{14})", body)
                header_time = datetime.strptime(header_clock, "%Y%m%d%H%M%S").replace(tzinfo=NY)
                assert header_time == accepted_date and accession in body
            day_end = datetime.combine(date.fromisoformat(filed), time.max, NY)
            conservative = max(accepted_date, day_end)
            captured = receipts[name]["observed_at"]
            sample = {"id": name, "data": {"document_id": accession, "revision": 1,
                      "published_at": utc(conservative), "available_at": utc(conservative),
                      "effective_at": utc(conservative), "ingested_at": captured}}
            outcomes = {}
            boundary = {
                "just_before_bound": utc(conservative - timedelta(microseconds=1)),
                "at_bound": utc(conservative),
                "archive_receipt": captured,
            }
            for clock, cutoff in {**cutoffs, **boundary}.items():
                outcomes[clock] = {}
                for mode in ("historical_research", "replay"):
                    try:
                        outcomes[clock][mode] = phase.visible_version([sample], cutoff, mode)
                    except phase.p1.Rejection as error:
                        assert str(error) == NOT_AVAILABLE
                        outcomes[clock][mode] = NOT_AVAILABLE
            assert outcomes["just_before_bound"] == {"historical_research": NOT_AVAILABLE, "replay": NOT_AVAILABLE}
            assert outcomes["at_bound"] == {"historical_research": name, "replay": NOT_AVAILABLE}
            assert outcomes["archive_receipt"]["replay"] == name
            for clock in cutoffs:
                assert outcomes[clock]["replay"] == NOT_AVAILABLE
            record["01"] = {
                "clock_basis": "EDGAR acceptance is recorded separately. End of SEC filing date in ET, or later SEC acceptance, is the conservative archival public clock. First dissemination time is unknown. Replay uses the observed local archival receipt.",
                "test_input": sample, "outcomes": outcomes,
            }
        docs[name] = record
    return docs


def classify_rule(original, row, rule, venue_issues, sic_issues, date_key, separation=None, sic=None):
    ticker = row["ticker"]
    evidence = row["source_rows"]
    source = {k: dict(v["observed"]) for k, v in evidence.items()}
    master = dict(original)
    life = {k: v if v is not None else "" for k, v in source["life_line"].items()}
    if separation:
        life["common_unit_separation_dates"] = separation
    if sic:
        source["sic_line"]["sic_code"] = sic
        sic_issues = sic_issues - {ticker}
    ctx = SimpleNamespace(
        life={ticker: life}, exchanges={ticker: [source["exchange_line"]]},
        sics={ticker: [source["sic_line"]]}, venue_bad=venue_issues, sic_bad=sic_issues,
        # Original D88 result already passed the earlier explicit-unit predicate.
        unit_perms=set(),
    )
    return rule.classify_v2(master, ctx, date_key)


def assertion_state(quali, reason):
    assert quali["reason"] == reason, (quali["sym"], quali["reason"])
    return quali["reason"]


def build_report():
    receipts = load_receipts()
    prev = read(OLD / "RESULT.json")
    for pin in prev["deliverables"]:
        if Path(pin["path"]).name in {"readback.json", "unresolved_members.json", "patch_history_node.py"}:
            shared.verify(pin)
    gaps = read(OLD / "unresolved_members.json")
    selected = {row["native"]: row for row in gaps["members"] if row["reason"] in {
        "UNKNOWN_COMMON_BEFORE_EXPLICIT_UNIT_SEPARATION", "UNKNOWN_HISTORICAL_SIC_REIT_SCREEN"}}
    assert set(selected) == {*CASES, 121812, 197519, 124754, 114838}
    node = gaps["node"]
    day = node["date_key"]
    manifest = shared.tracked(D88 / "delivery_manifest.json")
    members = manifest["members"]
    snap = read(shared.verify(members["run_v1/premath_snapshot.json"]))
    ix, = [i for i, r in enumerate(snap["node_order"]) if r["node"]["key"] == "HISTORY:201701"]
    assert snap["node_order"][ix]["node"] == node
    frozen = shared.raster_row(shared.verify(members["run_v1/premath_rosters.npz"]), ix)
    strict_rows = read(shared.verify(members["run_v1/strict_same_provider_201801.json"]))["rows"]
    target, = [r for r in strict_rows if r["source_id"].endswith(":MeanRankRevGrowth")
               and r["security_id"] == "SHARADAR:109765"]
    assert target["value_status"] == "HELD" and target["raw_value"] is None
    cutoffs = {"roster": node["known_at_model"], "financial": node["asof_at"],
               "d88_signal": target["signal_available_at"]}
    research = BOARD / "research/real_handoff.py"
    p1 = BOARD.parent / "V1.2_P1共用测试包_1.0.0/verify.py"
    for source in (research, p1):
        shared.INPUTS[str(source)] = shared.record(source)
    phase = load_module("actual_01_visibility", research)
    docs = collect_sources(receipts, cutoffs, phase)

    recovery = (D88.parent / "D_资格节点边界与压缩预算修复_v65/real_roster_recovery_v2/index.json")
    source_pins = shared.tracked(recovery)["source_locator_pins"]
    binding = shared.tracked(HANDOFF / "reference_pool_CHNR_qualification_materialized_v4/QUALIFICATION_BINDING.json")
    rule = load_module("frozen_legacy_v2", shared.verify(binding["payload"]["original_rules"]["predicate"]))
    venue_issues, sic_issues = (read(shared.verify(source_pins[name])) for name in
                                ("exchange_chain_issues.json", "sic_chain_issues.json"))
    master = shared.verify(source_pins["security_master_native.csv"])
    lines = {row["source_rows"]["master_line"]["physical_line"] for row in selected.values()}
    raw_master = shared.selected_csv(master, lines, ("ticker", "permaticker", "category", "isdelisted", "lastpricedate",
                                             "cusips", "current_company_cik_candidate"))
    results = {}
    candidate = {name: field.copy() for name, field in frozen.items()}

    def visible(names):
        for name in names:
            assert docs[name]["01"]["outcomes"]["roster"]["historical_research"] == name, name

    def retain(row, reason, status, sources, gap):
        results[str(row["native"])] = {**row, "baseline_state_code": 2, "historical_evidence_state": status,
                                      "retained_or_candidate_reason": reason, "evidence_files": sources,
                                      "remaining_gap": gap, "local_2017_replay": "HELD_NO_CONTEMPORARY_INGEST"}

    flags = {"venue_issues": {v["ticker"] for v in venue_issues}, "sic_issues": {v["ticker"] for v in sic_issues}}
    evidence_notes = {
        124377: "Issuer's November 2015 filing and 2016 CUSIP filing identify Class A separately from BLVDU.",
        124266: "Issuer 8-K sets date; the independent 2016-09-30 13F reports COM 55378T104 after the separation session.",
        124633: "Use stable historical common CUSIP 47632B102. April 8-K gives announced common ticker JSYNC. Later JSYN tickers are unnecessary to the conclusion; exact symbol transition unresolved.",
        124317: "Issuer 10-Q repeats common commencement and Nasdaq symbols; September 23 common CUSIP filing ties the same native. Later 10-K is only retrospective corroboration.",
    }
    for native, row in selected.items():
        locators = row["source_rows"]
        master_loc = locators["master_line"]["physical_line"]
        original = raw_master[master_loc]
        idx, = np.flatnonzero(frozen["native"] == native)
        frozen_reason = snap["axes"]["reason_dictionary"][str(frozen["reason"][idx])]
        assert frozen["state"][idx] == 2 and frozen_reason == row["reason"]
        assert all(int(frozen[k][idx]) == v["physical_line"] for k, v in locators.items())
        baseline = classify_rule(original, row, rule, date_key=day, **flags)
        assertion_state(baseline, frozen_reason)

        if native in CASES:
            common, unit, cusip, start, release, identity = CASES[native]
            assert cusip in original["cusips"].split()
            assert unit == locators["life_line"]["observed"]["prior_unit_tickers"]
            assert start <= day < locators["life_line"]["observed"]["common_unit_separation_dates"]
            names = [release, identity]
            visible(names)
            verdict = classify_rule(original, row, rule, date_key=day, separation=start, **flags)
            assertion_state(verdict, "ELIGIBLE_VENDOR_RECONSTRUCTION")
            candidate["state"][idx], candidate["reason"][idx] = 1, 3
            retain(row, verdict["reason"], "CANDIDATE_ELIGIBLE", names, evidence_notes[native])
            results[str(native)].update({"historical_common_symbol_as_announced": common, "historical_unit_symbol": unit,
                                         "historical_common_cusip": cusip, "historical_separation_session": start})
        elif native == 121812:
            names = ["gsht_prospectus.htm", "gsht_ipo.htm", "gsht_jan19.htm", "gsht_jan26.htm",
                     "gsht_jan23_13g_1.htm", "gsht_jan23_13g_2.htm", "gsht_jan24_13g.htm"]
            visible(names)
            assert docs["gsht_sep8k_late.htm"]["01"]["outcomes"]["roster"]["historical_research"] == NOT_AVAILABLE
            assert {"382867109", "382867208"} <= set(original["cusips"].split())
            # Require exact January 8-K coverage in the issuer filing inventory.
            z = read(OUT / "raw/CIK0001682745.json")["filings"]["recent"]
            actual_jan_8k = {no for d, form, no in zip(z["filingDate"], z["form"], z["accessionNumber"])
                             if "2017-01-10" <= d <= day and form == "8-K"}
            assert actual_jan_8k == {docs["gsht_jan19.htm"]["accession"], docs["gsht_jan26.htm"]["accession"]}
            candidate["state"][idx], candidate["reason"][idx] = 0, 11
            retain(row, EXCLUSION, "CANDIDATE_EXCLUDED", names,
                   "January 13Gs say the Class A had no CUSIP and the unit had 382867208. Prospectus requires early permission and notice; all issuer 8-Ks at cutoff were read. March 6 actual separation is corroborative only. Class A and the unit remain separate.")
            results[str(native)].update({"historical_unit_cusip": "382867208", "common_cusip_at_cutoff": None,
                                         "later_common_cusip": "382867109", "issuer_jan_8k_accessions": sorted(actual_jan_8k),
                                         "later_corroboration": ["gsht_sep8k_late.htm", "gsht_cusip_late.xml"]})
        elif native == 197519:
            names = ["dspg_q3_header.sgml", "dspg_cusip.htm"]
            visible(names)
            assert docs["dspg_feb02_header.sgml"]["01"]["outcomes"]["roster"]["historical_research"] == NOT_AVAILABLE
            assert original["current_company_cik_candidate"] == "0000915778" and original["cusips"] == "23332B106"
            verdict = classify_rule(original, row, rule, date_key=day, sic="3674", **flags)
            assertion_state(verdict, "ELIGIBLE_VENDOR_RECONSTRUCTION")
            candidate["state"][idx], candidate["reason"][idx] = 1, 3
            retain(row, verdict["reason"], "CANDIDATE_ELIGIBLE", names,
                   "Use issuer's dated SEC SIC 3674 with same CUSIP, limited to this January node. Historical whole-ticker quarantine is frozen.")
            results[str(native)].update({"historical_sec_sic": "3674", "historical_common_cusip": "23332B106",
                                         "later_corroboration": ["dspg_feb02_header.sgml"]})
        elif native == 124754:
            names = ["iep_q3_header.sgml", "iep_jan23_header.sgml", "iep_q3.htm", "iep_cusip.xml"]
            visible(names)
            assert "451100101" in original["cusips"].split()
            retain(row, "HISTORICAL_SIC_RESOLVED_SECURITY_CLASS_REQUIRES_POLICY", "RETAIN_UNKNOWN", names,
                   "SEC issuer CIK has archived 3714 (not reconstructed 2911); both pass 6798. The same CUSIP is an LP depositary unit. Explicitly resolve inclusion under ordinary-share contract and bind listing type before altering roster.")
            results[str(native)].update({"historical_sec_sic": "3714", "instrument_cusip": "451100101",
                                         "security_type": "LIMITED_PARTNERSHIP_DEPOSITARY_UNIT"})
        else:
            assert native == 114838 and original["cusips"] == "861811107"
            visible(["sgbk_cusip.htm"])
            names = ["sgbk_cusip.htm", "sgbk_fed_2016q2.pdf", "sgbk_fed_2016q3.pdf", "sgbk_bank_status_late.htm"]
            retain(row, frozen_reason, "RETAIN_UNKNOWN", names,
                   "CUSIP bound by 2016 SEC filing. Federal Reserve rows independently identify state nonmember commercial bank RSSD 3339046; quarterly labels do not certify a contemporaneous exact SIC or publication minute. Need an authorized historical SIC or adopted crosswalk and actual public clock.")
            results[str(native)].update({"historical_common_cusip": "861811107", "fed_rssd": "3339046",
                                         "historical_sec_sic": None})

    changed_states = {int(native) for native in frozen["native"][candidate["state"] != frozen["state"]]}
    changed_reasons = {int(native) for native in frozen["native"][candidate["reason"] != frozen["reason"]]}
    assert changed_states == changed_reasons == {*CASES, 121812, 197519}
    assert set(candidate["reason"]) - set(frozen["reason"]) <= {11}
    for key in frozen.keys() - {"state", "reason"}:
        np.testing.assert_array_equal(candidate[key], frozen[key])
    expected = shared.census(frozen["state"])
    revised = shared.census(candidate["state"])
    assert expected == {"EXCLUDED": 18478, "ELIGIBLE": 2340, "UNKNOWN": 234}
    assert revised == {"EXCLUDED": 18479, "ELIGIBLE": 2345, "UNKNOWN": 228}
    report = {
        "status": "PASS_BOUNDED_HISTORICAL_EVIDENCE_REPLAY", "node": node, "01_cutoffs": cutoffs,
        "baseline": expected, "candidate": revised, "keys_verified": len(frozen["native"]),
        "qualifying_scope": "historical public evidence candidate, isolated node, no 2017 local ingestion",
        "reason_code_11_candidate_only": EXCLUSION, "candidates": sorted(changed_states),
        "unresolved_in_scope": [114838, 124754], "strict_usable_added": 0, "formal_credit": 0,
        "frozen_factor": {k: target[k] for k in ("security_id", "period_id", "value_status", "reason", "raw_value")},
        "cases": results, "sources": docs, "local_frozen_and_code_inputs": list(shared.INPUTS.values()),
    }
    return report, candidate


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    report, candidate = build_report()
    raster = OUT / "public_evidence_candidate_HISTORY_201701.npz"
    receipt = OUT / "historical_replay.json"
    if args.verify:
        assert report == read(receipt)
    else:
        np.savez_compressed(raster, **candidate, node=np.array("HISTORY:201701"))
        shared.save(receipt, report)
    with np.load(raster, allow_pickle=False) as loaded:
        assert loaded["node"].item() == "HISTORY:201701"
        shared.compare(candidate, {key: loaded[key] for key in candidate})
    print(f"PASS 8 cases, {report['keys_verified']} frozen keys, "
          "5 historical eligibility candidates, 1 historical exclusion, 2 retained UNKNOWN, strict factor HELD")


if __name__ == "__main__":
    main()
