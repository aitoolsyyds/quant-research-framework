"""Replay public AMTX short-term evidence matched to the original June 2021 Mom12m target."""
import argparse
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
from zipfile import ZipFile

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
MAP = HERE.parents[2]
PROJECT = HERE.parents[4]
SELECTION = HERE.parents[1] / "selection"
TARGET = SELECTION / "candidates/Mom12m-202106.json"
INDEX_PATH = MAP / "V1.2中控联调/historical_open_coverage.json"
LICENSE = PROJECT / "因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2/修正与框架交接.md"
TICKERS = PROJECT / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01/clean/tickers.parquet"
CASE = HERE / "amtx_short_term_case.json"
CASE_ID = "amtx-russell-reconstitution-short-term-202106"
SECURITY_ID = "SHARADAR:198722"
CIK = "0000738214"
SYMBOL = "AMTX"
SECURITY = f"SEC-CIK:{CIK}:COMMON"
SOURCE_SHA = "8f61f5faff5ec7e412367dfe3f0051e76536503526b01a3caaba89e6770e986a"
CAPTURE_SHA = "e04d07865d0095cf773d2187379fcfc7a739deb3a23e039a7dc59eb3a5325a12"
TARGET_SHA = "4efc6831d7bec989779d0357221d82a017b400ed4b2b5d23426b572f395b386b"
SEC_SUBMISSION_SHA = "24d6ad8733ea65231e3174b9b1cc5165c395e679fa41f5f62e45cb3e8d562ce4"

sys.path.insert(0,str(HERE.parent))
from real_handoff import SEC, digest, p1, stamp, visible_version


def load(path, expected=None):
    raw = path.read_bytes()
    p1.require(expected is None or sha256(raw).hexdigest() == expected, "FROZEN_REFERENCE_MISMATCH")
    return json.loads(raw)


def ref(path):
    return {"path":str(path.relative_to(PROJECT)), "sha256":sha256(path.read_bytes()).hexdigest()}


def known(source, at, policy):
    try:
        return visible_version([source], at, policy) is not None
    except p1.Rejection as error:
        if str(error) != "EVIDENCE_UNAVAILABLE":
            raise
        return False


def pdf_anchor(filename, anchors, captures):
    source = captures[filename]
    payload = (HERE / filename).read_bytes()
    p1.require(source["http_status"] == 200 and len(payload) == source["bytes"]
               and sha256(payload).hexdigest() == source["sha256"], "OFFICIAL_SCHEDULE_CAPTURE_MISMATCH")
    pdf = subprocess.run(["pdftotext", "-layout", str(HERE/filename), "-"], text=True, capture_output=True, check=True)
    words = " ".join(pdf.stdout.split())
    p1.require(all(a in words for a in anchors), "OFFICIAL_SCHEDULE_TEXT_MISMATCH")


def replay(archived_at):
    sources = load(HERE/"sources.json", SOURCE_SHA)
    captures = load(HERE/"public_capture.json", CAPTURE_SHA)
    pdf_anchor("provider_schedule.pdf", ("preliminary lists", "Monday, June 28"), captures)
    pdf_anchor("exchange_schedule.pdf", ("take effect on Monday, June 28, 2021", "Friday, June 25, 2021"), captures)
    p1.require(all(captures[name]["http_status"] == 403 for name in
                   ("issuer_index.html","issuer_alternative.html","issuer_later.html")),
               "ISSUER_CAPTURE_STATUS_CHANGED")

    original = load(TARGET,TARGET_SHA)
    target = original["target"]
    p1.require(original["target_id"] == digest(target) and target["scope"] == "historical_research_only"
               and target["publisher"] == "02" and target["factor_id"] == "Mom12m", "ORIGINAL_TARGET_MISMATCH")
    row, = [p for p in target["positions"] if p["security_id"] == SECURITY_ID]
    p1.require(row["rank"] == 6 and row["target_weight"] == "0.1", "AMTX_ORIGINAL_RANK_MISMATCH")
    score_receipts = TARGET.parent/"receipts.json"
    score, = [item for item in load(score_receipts) if item["batch_id"] == target["batch_id"]]
    p1.require(score["bindings"] == target["bindings"] and score["decision_at"] == target["decision_at"]
               and score["batch_status"] == "COMPLETE_NONEMPTY", "ORIGINAL_SCORE_RECEIPT_MISMATCH")
    decision = stamp(datetime.fromisoformat(target["decision_at"]))
    opening = stamp(datetime.fromisoformat(target["earliest_execution_at"]))
    p1.require((decision, opening) == ("2021-06-30T20:00:01Z","2021-07-01T13:30:00Z"), "DECISION_OR_SESSION_MISMATCH")

    rows = pq.read_table(TICKERS, columns=["ticker","exchange","category","secfilings"],
                         filters=[("permaticker","==",SECURITY_ID.split(":")[1])]).to_pylist()
    identity = {(r["ticker"],r["exchange"],r["category"],r["secfilings"]) for r in rows}
    check_identity, = identity
    ticker, venue, kind, filings_url = check_identity
    p1.require((ticker, venue, kind) == (SYMBOL, "NASDAQ", "Domestic Common Stock")
               and filings_url.endswith("CIK="+CIK), "SECURITY_CIK_OR_CLASS_MISMATCH")
    with ZipFile(SEC/"submissions.zip") as archive:
        raw = archive.read(f"CIK{CIK}.json")
    p1.require(sha256(raw).hexdigest() == SEC_SUBMISSION_SHA, "LOCAL_SEC_MEMBER_SHA_MISMATCH")
    local = json.loads(raw)["filings"]["recent"]
    accessions = ("0001654954-21-006815","0001654954-21-008793")
    verified = {}
    for accession, name in zip(accessions, ("issuer_sec_identity_and_sales_agreement","issuer_later_q2_result")):
        pos = local["accessionNumber"].index(accession)
        clock = stamp(datetime.fromisoformat(local["acceptanceDateTime"][pos]))
        p1.require(clock == sources[name]["available_at"] and local["form"][pos] == "8-K", "LOCAL_SEC_CLOCK_MISMATCH")
        verified[accession] = clock

    available = {}
    unavailable = []
    all_evidence = {}
    for key, meta in sources.items():
        bound = meta["available_at"]
        if bound is None:
            continue
        entry = {"id":key, "data":{"document_id":key,"revision":1,"published_at":meta["published_at"],
                                  "available_at":bound,"effective_at":bound,"ingested_at":archived_at}}
        all_evidence[key] = entry
        if known(entry,decision,"historical_research"):
            available[key] = bound
        else:
            unavailable.append(key)
        p1.require(not known(entry,decision,"replay"), "NO_2021_PROJECT_RECEIPT_IS_EXPECTED")
    p1.require(set(available) == {"issuer_preliminary_index","index_provider_schedule","issuer_sec_identity_and_sales_agreement",
                                 "issuer_worley_alternative"}
               and unavailable == ["issuer_later_q2_result","fund_holdings_available_later"], "HISTORICAL_PIT_MEMBERSHIP_MISMATCH")
    index_notice = all_evidence["issuer_preliminary_index"]
    moment = datetime.fromisoformat(sources["issuer_preliminary_index"]["available_at"])
    p1.require(not known(index_notice,stamp(moment-timedelta(microseconds=1)),"historical_research")
               and known(index_notice,stamp(moment),"historical_research"), "ISSUER_DAY_BOUNDARY_MISMATCH")

    price, = [r for r in load(INDEX_PATH)["observations"] if r["target_id"] == original["target_id"]
              and r["security_id"] == SECURITY_ID]
    p1.require(price["source_target_sha256"] == TARGET_SHA and price["ticker_at_observation"] == SYMBOL
               and price["open_at_utc"] == target["earliest_execution_at"]
               and price["quote_state"] == "RESEARCH_OPEN_OBSERVED" and price["unadjusted_execution_price"] is None
               and price["intraday_available_size"] is None, "RETROSPECTIVE_PRICE_BOUNDARY_MISMATCH")
    card = {
        "publisher":"01", "purpose":"bounded_public_historical_research", "path":"short_term", "symbol":SYMBOL,
        "decision":"research_observation_only", "decision_at":decision, "instrument_id":SECURITY,
        "licensed_score_security_id":SECURITY_ID, "currency":"USD", "listing_mic":"XNAS",
        "evidence_ids":list(available), "short_term_event":"2021 Russell reconstitution schedule",
        "support":["Issuer pre-announced preliminary Russell selection and FTSE confirmed the overall June 28 effective schedule."],
        "counter_evidence":["The original 02 cutoff follows the scheduled effective date. No new buy catalyst at that cutoff was established.",
                            "Issuer-level final membership and passive flows are unverified, and contemporaneous commercial announcements provide alternative explanations."],
        "case_review_ends_at":stamp(datetime.fromisoformat(target["expires_at"])),
        "final_issuer_index_membership_at_cutoff":None, "passive_share_demand_at_cutoff":None,
        "execution_eligible":False, "buy_price_cap":None, "executable_quote_usd":None, "valid_until":None, "order_target":None,
    }
    card["card_id"] = digest(card)
    return {
        "case_id":CASE_ID,"candidate_status":"REVIEW_ONLY_UNREGISTERED", "card":card,
        "research_material_archived_at":archived_at, "historical_project_ingestion":None,
        "same_security":{"provider_id":SECURITY_ID,"issuer_id":SECURITY,"official_8k_alias":SYMBOL,"kind":kind,
                         "local_sec_submission_member_sha256":SEC_SUBMISSION_SHA,"local_sec_8k_clocks":verified,
                         "source_master":str(TICKERS.relative_to(PROJECT))},
        "original_02":{"target":ref(TARGET),"score_receipts":ref(score_receipts),"target_id":original["target_id"],
                       "batch_id":target["batch_id"],"decision_at":decision,"scheduled_next_open":opening,
                       "rank":row["rank"],"score":row["score"],"original_weight":row["target_weight"]},
        "evidence_manifest":ref(HERE/"sources.json"),"public_capture_manifest":ref(HERE/"public_capture.json"),
        "historically_visible":available,"explicitly_excluded_at_cutoff":unavailable,
        "period_end_not_publication_date":True,
        "research_price_observation":{"read_only_reference":ref(INDEX_PATH),
            "price_basis":price["observed_price_basis"],"scheduled_open_at":opening,"purpose":"retrospective_open_only",
            "unadjusted_execution_price":None,"historical_quote_receive_at":None},
        "local_licensed_use":{"record":ref(LICENSE), "scope":"already_approved_local_historical_research",
                              "production_quote_entitlement":None, "actual_case_registration_approval":None},
        "target_status":"NO_ANALYSIS_TARGET", "analysis_target":None,"order_target":None,
        "blockers":["No observed historical project receipt","Case not registered in current 02 source registry",
                    "No proven historical funding or approved strategy action for the case",
                    "No trade-grade pre-decision quote or price condition with applicable entitlement",
                    "No proof of final issuer-specific index event or released flow data at decision"],
    }


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode",choices=("freeze","replay"))
    mode=parser.parse_args().mode
    if mode=="freeze":
        artifact=replay(stamp(datetime.now(timezone.utc)))
        with CASE.open("x") as handle:
            handle.write(json.dumps(artifact,indent=2,ensure_ascii=False)+"\n")
        print(ref(CASE)["sha256"])
    else:
        print(json.dumps(replay(load(CASE)["research_material_archived_at"]),indent=2,ensure_ascii=False))


if __name__=="__main__":
    main()
