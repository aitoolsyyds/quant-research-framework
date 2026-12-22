"""Read-only replay of the two Key Energy security issues against the D88 nodes."""
import argparse
from datetime import date, datetime, time, timedelta
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
from xml.etree import ElementTree

import numpy as np

HERE = Path(__file__).resolve().parent
RAW = HERE / "raw"
LANE = HERE.parent
SPEC = spec_from_file_location("prior_intake_audit", LANE / "wave9/audit_intake.py")
w9 = module_from_spec(SPEC)
SPEC.loader.exec_module(w9)
w7, frozen = w9.w7, w9.frozen
NATIVE = 199074
OLD_CUSIP = "492914106"
NEW_CUSIP = "49309J103"
LATER_CUSIP = "49309J202"

PATTERNS = {
    "old_2014_10k.htm": (r"Common Stock, \$0\.10 par value New York Stock Exchange",
                         r"common stock is traded on the New York Stock Exchange .*?under the symbol .KEG"),
    "old_2015_10q.htm": (r"As of October 30, 2015.{0,110}outstanding shares of common stock",),
    "old_nyse_2015_notice_8k.htm": (r"NYSE.{0,200}average closing price", r"On September 2, 2015"),
    "old_cusip_npx.htm": (r"KEY ENERGY SERVICES, INC\. Ticker: KEG Security ID: 492914106",),
    "old_cusip_npx_index.htm": (r"Filing Date 2014-\d\d-\d\d Accepted ",),
    "suspension_exchange.htm": (r"NEW YORK, July 27, 2016", r"Trading in the Company.s common stock will be suspended immediately"),
    "suspension_issuer.htm": (r"July 27, 2016", r"common stock will begin trading on the OTC Pink"),
    "otc_2016_10q.htm": (r"under the symbol .KEG. throughout the first and second quarter", r"now being traded on the OTC Pink under the symbol .KEGX"),
    "old_form25_notice.htm": (r"remove the entire class of common stock", r"September 19, 2016", r"on July 27, 2016"),
    "old_delist_8k.htm": (r"September 6, 2016", r"Key Energy Services"),
    "otc_effective_2016_ex99.htm": (r"Effective July 28, 2016, Key.s common stock commenced trading on the OTC Pink marketplace under the symbol .KEGX",
                                   r"common stock was delisted from the NYSE on September 6, 2016"),
    "new_register_8a.htm": (r"Common Stock, \$0\.01 par value New York Stock Exchange", r"emerged from the bankruptcy proceedings on December 15, 2016"),
    "new_effective_8k.htm": (r"On December 15, 2016.{0,55}the Plan became effective",
                            r"all previously issued and outstanding shares.{0,85}Pre-Effective Date Common Stock were cancelled",
                            r"expected to commence trading on the NYSE on December 16, 2016"),
    "new_issuer_release.htm": (r"received approval to list its new common stock on the New York Stock Exchange",
                               r"expected to commence on December 16, 2016"),
    "old_termination_15.htm": (r"new shares of common stock, par value \$0\.01 per share, on December 15, 2016",
                               r"which are listed on the New York Stock Exchange under the symbol .KEG", r"Date: December 16, 2016"),
    "new_cusip_13g.htm": (r"Common Stock, \$0\.01 par value \(Title of Class of Securities\) 49309J103",
                          r"December 15, 2016"),
    "new_cusip_13d.htm": (r"Common Stock, par value \$0\.01 per share \(Title of Class of Securities\) 49309J103",
                          r"December 15, 2016"),
    "new_near_cutoff_8k.htm": (r"January 30, 2017", r"Key Energy Services"),
    "new_trade_confirmation_10k.htm": (r"December 16, 2016, the date such common stock was listed on the NYSE, through January 31, 2017",),
    "next_delisting_2019_8k.htm": (r"Common Stock, \$0\.01 par value KEG New York Stock Exchange",
                                   r"On November 27, 2019.{0,180}New York Stock Exchange"),
    "next_cusip_2020_13d.htm": (r"Common Stock.{0,90}\(Title of Class of Securities\) 49309J202",
                                r"March 6, 2020"),
}
EXTRA = {"old_form25.xml", "nyse_traded_volume_201612.pdf"}
NON_SEC_CLOCK = {"suspension_exchange.htm", "nyse_traded_volume_201612.pdf"}


def inputs():
    docs = {}
    for manifest_name, receipt_name in (("public_sources.json", "archive_receipt.json"),
                                        ("supplement_sources.json", "supplement_receipt.json")):
        manifest, receipt = (frozen.tracked(HERE / n) for n in (manifest_name, receipt_name))
        assert set(manifest) == set(receipt)
        for name, entry in receipt.items():
            path = RAW / name
            assert manifest[name] == entry["url"] and entry["status"] == 200
            actual = frozen.record(path)
            assert (actual["bytes"], actual["sha256"]) == (entry["bytes"], entry["sha256"]), name
            docs[name] = {"path": str(path), **entry}
    assert set(docs) == set(PATTERNS) | EXTRA
    return docs


def note_locations(name, body):
    snippets = []
    for pattern in PATTERNS[name]:
        match = re.search(pattern, body, re.I)
        assert match, (name, pattern)
        snippets.append({"regex": pattern, "start_character": match.start(),
                         "end_character_exclusive": match.end()})
    return snippets


def official_index():
    archive = w9.STAGING / "submissions.zip"
    row, command = w9.unzip_bytes(archive, ["CIK0000318996.json"])
    data = json.loads(row)["filings"]["recent"]
    return data, command


def sec_record(name, doc, data, npx_index):
    if name in NON_SEC_CLOCK:
        return None
    if name.startswith("old_cusip_npx"):
        accession, filed, accepted = re.search(
            r"SEC Accession No\. (\S+) Filing Date (\d{4}-\d{2}-\d{2}) Accepted (\d{4}-\d{2}-\d{2} \d\d:\d\d:\d\d)",
            npx_index).groups()
        actual = w7.utc(datetime.fromisoformat(accepted).replace(tzinfo=w7.NY))
        return {"accessionNumber": accession, "filingDate": filed, "acceptanceDateTime": actual,
                "form": "N-PX", "filed_clock_basis": "official accession filing index"}
    compact = doc["url"].split("/")[-2]
    i, = [i for i, accession in enumerate(data["accessionNumber"])
          if accession.replace("-", "") == compact]
    return {field: data[field][i] for field in ("accessionNumber", "filingDate", "acceptanceDateTime",
                                               "form", "reportDate", "primaryDocument")}


def verify_public_clock(phase, doc_name, doc, record, cutoffs):
    published = max(datetime.fromisoformat(record["acceptanceDateTime"]),
                    datetime.combine(date.fromisoformat(record["filingDate"]), time.max, w7.NY))
    capture = doc["observed_at"]
    row = {"id": doc_name, "data": {**dict.fromkeys(("published_at", "available_at", "effective_at"), w7.utc(published)),
                                  "ingested_at": capture, "document_id": record["accessionNumber"], "revision": 1}}
    outcomes = {}
    windows = {**cutoffs, "one_microsecond_before_public_bound": w7.utc(published - timedelta(microseconds=1)),
               "at_public_bound": w7.utc(published), "at_our_archive_read": capture}
    for name, bound in windows.items():
        outcomes[name] = {}
        for mode in ("historical_research", "replay"):
            try:
                value = phase.visible_version([row], bound, mode)
            except phase.p1.Rejection as error:
                assert str(error) == w7.NOT_AVAILABLE
                value = w7.NOT_AVAILABLE
            expected_public = published <= datetime.fromisoformat(bound)
            expected_ingest = datetime.fromisoformat(capture) <= datetime.fromisoformat(bound)
            assert value == (doc_name if expected_public and (mode == "historical_research" or expected_ingest)
                             else w7.NOT_AVAILABLE)
            outcomes[name][mode] = value
    return {"clock_input": row, "outcomes": outcomes}


def original_points():
    recovered = w9.checked_delivery("wave9", "intake_reverse_trace.json")
    closure = recovered["supplemental_KEGX_HOLD"]
    manifest = frozen.tracked(frozen.D88 / "delivery_manifest.json")["members"]
    snapshot = w7.read(frozen.verify(manifest["run_v1/premath_snapshot.json"]))
    path = frozen.verify(manifest["run_v1/premath_rosters.npz"])
    pair = closure["pairs"]
    with np.load(path, allow_pickle=False) as arrays:
        assert len(set(arrays["native"])) == 21052
        i, = np.flatnonzero(arrays["native"] == NATIVE)
        number = int(arrays["master_line"][i])
        for key, before in pair.items():
            row = before["d88_node_index"]
            assert snapshot["node_order"][row]["node"]["key"] == key
            assert (arrays["state"][row,i], arrays["reason"][row,i]) == (2,8)
            assert arrays["exchange_line"][row,i] == before["actual_physical_source"]["physical_line_start"]
    master_path = Path(closure["pairs"]["HISTORY:201601"]["actual_physical_source"]["source"]).with_name("security_master_native.csv")
    index = frozen.D88.parent / "D_资格节点边界与压缩预算修复_v65/real_roster_recovery_v2/index.json"
    source = frozen.tracked(index)["source_locator_pins"]["security_master_native.csv"]
    assert Path(source["path"]) == master_path
    master_rows = frozen.selected_csv(frozen.verify(source), {number},
                                      ("permaticker","ticker","name","category","cusips","firstadded","lastupdated",
                                       "current_company_cik_candidate","figi"))
    master = master_rows[number]
    assert number == 10479 and master["permaticker"] == str(NATIVE) and master["ticker"] == "KEGX"
    assert set(master["cusips"].split()) == {OLD_CUSIP, NEW_CUSIP, LATER_CUSIP}
    assert master["current_company_cik_candidate"] == "0000318996"
    assert master["category"] == "Domestic Common Stock"
    strict = w7.read(frozen.verify(manifest["run_v1/strict_same_provider_201801.json"]))
    target, = (r for r in strict["rows"] if r["security_id"] == "SHARADAR:109765"
               and r["source_id"].endswith(":MeanRankRevGrowth"))
    assert target["value_status"] == "HELD" and target["raw_value"] is None
    return pair, {"path":str(master_path),"physical_line":number,"row":master}, target, recovered["provider"]


def run():
    pair, master, target, previous_provider = original_points()
    docs = inputs()
    registry, command = official_index()
    phase_path = frozen.BOARD / "research/real_handoff.py"
    p1_path = frozen.BOARD.parent / "V1.2_P1共用测试包_1.0.0/verify.py"
    for p in (phase_path,p1_path,LANE/"wave9/audit_intake.py",LANE/"wave8/replay.py",
              LANE/"wave7/replay_history_201701.py",LANE/"wave7/fetch_public.py",LANE/"wave6/patch_history_node.py"):
        frozen.INPUTS[str(p)] = frozen.record(p)
    phase = w7.load_module("actual_01_for_keg", phase_path)
    cutoffs = {key: value["node"]["known_at_model"] for key, value in pair.items()}
    index_body = w7.text_for(RAW / "old_cusip_npx_index.htm")
    for name, doc in docs.items():
        if name in PATTERNS:
            doc["content_locators"] = note_locations(name, w7.text_for(RAW / name))
        record = sec_record(name, doc, registry, index_body)
        if record:
            doc["sec_record"] = record
            doc["01"] = verify_public_clock(phase, name, doc, record, cutoffs)
    removal = ElementTree.parse(RAW / "old_form25.xml")
    assert removal.findtext("exchange/cik") == "0000876661"
    assert removal.findtext("issuer/cik") == "318996"
    assert removal.findtext("descriptionClassSecurity") == "Common Stock"
    assert removal.findtext("signatureData/signatureDate") == "2016-09-06"
    cert_index, = [i for i,a in enumerate(registry["accessionNumber"]) if a == "9999999997-16-027785"]
    nyse_certificate_metadata = {k:registry[k][cert_index] for k in
                                 ("acceptanceDateTime","filingDate","form","accessionNumber","primaryDocument")}
    assert nyse_certificate_metadata["form"] == "CERTNYS"
    nyse_pdf, = re.finditer(r"^\s*KEG\s+([\d,]+)\s*$",
                            w7.text_for(RAW / "nyse_traded_volume_201612.pdf"), re.M)
    assert nyse_pdf.group(1) == "1,173,868"
    docs["nyse_traded_volume_201612.pdf"]["observed"] = {"symbol":"KEG","month":"2016-12",
         "consolidated_total_shares": int(nyse_pdf.group(1).replace(",","")),
         "claim_scope":"Derives actual December symbol trading volume, not exact time of first trade."}
    points = {
        "HISTORY:201601": {"cusip":OLD_CUSIP,"security":"PRE_REORGANIZATION_COMMON_STOCK",
            "par_value_usd":"0.10","public_symbol":"KEG","public_venue":"NYSE",
            "historical_public_evidence":["old_2014_10k.htm","old_2015_10q.htm","old_cusip_npx.htm","old_nyse_2015_notice_8k.htm"],
            "after_cutoff_corroboration":["otc_2016_10q.htm"]},
        "HISTORY:201701": {"cusip":NEW_CUSIP,"security":"SUCCESSOR_COMMON_STOCK",
            "par_value_usd":"0.01","public_symbol":"KEG","public_venue":"NYSE",
            "historical_public_evidence":["new_register_8a.htm","new_effective_8k.htm","old_termination_15.htm",
                                         "new_cusip_13g.htm","new_cusip_13d.htm"],
            "after_cutoff_corroboration":["new_trade_confirmation_10k.htm"]},
    }
    assert pair["HISTORY:201601"]["node"]["date_key"] == "2016-01-29"
    assert pair["HISTORY:201701"]["node"]["date_key"] == "2017-01-31"
    for node, item in points.items():
        for name in item["historical_public_evidence"]:
            assert docs[name]["01"]["outcomes"][node] == {"historical_research":name,"replay":w7.NOT_AVAILABLE}
        for name in item["after_cutoff_corroboration"]:
            assert set(docs[name]["01"]["outcomes"][node].values()) == {w7.NOT_AVAILABLE}
        item.update({"baseline":pair[node],
            "archived_venue_differs":item["public_venue"] != pair[node]["decoded_venue_row"]["exchange"],
            "public_candidate_eligible":item["public_venue"] == "NASDAQ",
            "public_candidate_reason":"NOT_NASDAQ_AT_MONTH_END",
            "actual_contemporaneous_intake":None,
            "strict_state":"UNKNOWN_EXCHANGE_CHAIN_CONFLICT / HELD"})
    assert not points["HISTORY:201601"]["archived_venue_differs"]
    assert points["HISTORY:201701"]["archived_venue_differs"]

    sec = {d["sec_record"]["accessionNumber"]:{} for d in docs.values() if "sec_record" in d}
    sec[nyse_certificate_metadata["accessionNumber"]] = {}
    scan = w9.read_clock_files(sec,{str(NATIVE):{"cusips":[OLD_CUSIP,NEW_CUSIP,LATER_CUSIP]}})
    evidence = {
        "status":"PUBLIC_VENUE_CHAIN_RESOLVED_TWO_POINTS_STRICT_HELD",
        "master":master, "issuer_submissions_exact_read":command, "market_volume_corroboration":docs["nyse_traded_volume_201612.pdf"]["observed"],
        "nyse_cert_filing_index_only":nyse_certificate_metadata,
        "historical_chain":[
            {"session":"2016-01-29","cusip":OLD_CUSIP,"venue":"NYSE","symbol":"KEG","event":"OLD_COMMON_LISTING_CONFIRMED"},
            {"session":"2016-07-27","cusip":OLD_CUSIP,"venue":"NYSE","symbol":"KEG","event":"EXCHANGE_SUSPENDED_TRADING"},
            {"session":"2016-07-28","cusip":OLD_CUSIP,"venue":"OTC Pink","symbol":"KEGX","event":"OTC_TRADING_COMMENCED"},
            {"session":"2016-09-06","cusip":OLD_CUSIP,"event":"NYSE_FORM_25_SUBMITTED","authority":"NYSE Form 25 XML and SEC acceptance",
             "date_boundary":"Issuer later called September 6 the delist date. Exchange notice states September 19 as removal date. Both refer to regulatory listing; OTC trading began July 28."},
            {"session":"2016-09-19","cusip":OLD_CUSIP,"event":"FORM_25_EXCHANGE_NOTICED_REMOVAL_DATE"},
            {"session":"2016-12-15","old_cusip":OLD_CUSIP,"new_cusip":NEW_CUSIP,
             "event":"PLAN_EFFECTIVE_OLD_COMMON_CANCELED_NEW_COMMON_ISSUED_AND_NYSE_REGISTRATION"},
            {"session":"2016-12-16","cusip":NEW_CUSIP,"venue":"NYSE","symbol":"KEG","event":"SUCCESSOR_NYSE_LISTING",
             "support":"December 16 Form 15 reports listed shares; later 10-K dates the listing exactly. First transaction minute not in evidence."},
            {"session":"2017-01-31","cusip":NEW_CUSIP,"venue":"NYSE","symbol":"KEG","event":"SUCCESSOR_COMMON_LISTED"},
            {"session":"2019-11-27","cusip":NEW_CUSIP,"venue":"NYSE","symbol":"KEG","event":"LATER_NYSE_DELISTING_PROCEEDINGS",
             "effect_scope":"Later confirmation of NYSE predecessor venue to the second OTC transition; inadmissible at either study cutoff."},
            {"session":"2020-03-06","cusip":LATER_CUSIP,"event":"LATER_CUSIP_OBSERVED",
             "effect_scope":"Third CUSIP in frozen vendor master only. March 6 denotes disclosure event, not independently verified first market-trading date."},
        ],
        "cutoffs":cutoffs, "nodes":points,"archived_documents":docs,"scoped_intake_search":scan,
        "provider_existing_receipts":previous_provider["tables"],
        "clock_method":"SEC original acceptance and end of filing date based on immutable archival metadata. Earliest public minute is not assumed. For 01 replay, observed 2026 retrieval time is recorded, with actual historical intake null.",
        "frozen_factor":{k:target[k] for k in ("period_id","security_id","value_status","reason","raw_value")},
        "strict_membership_changes":0,"new_formal_keys":0,
        "public_candidate_predicate":"Contemporaneous instrument venue is NYSE in both observations. The frozen rule requires NASDAQ for eligibility. Candidate only, existing conflict not overwritten.",
        "minimum_to_close":"For each relevant historical issue and cutoff, bind receipt version and raw hash to SEC accession or equivalent original venue source, same CUSIP and native ID, and a timezone-qualified project intake time available by cutoff. Rerun actual 01 replay and seek adoption of CUSIP-effective dates for this HISTORY node.",
        "input_pins":list(frozen.INPUTS.values()),
    }
    return evidence


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--verify",action="store_true")
    args = parser.parse_args()
    report = run()
    out = HERE / "keg_listing_chain.json"
    if args.verify:
        assert w7.read(out) == report
    else:
        frozen.save(out,report)
    print("PASS KEG old/new ordinary CUSIPs; both January nodes NYSE, 201701 vendor mismatch; "
          "no contemporaneous intake; both strict states held")
