"""Record the reviewed Macy's counterevidence through the managed opportunity history."""
import argparse
from contextlib import closing
from decimal import Decimal
import json
from pathlib import Path
import sqlite3

from ..historical_performance.admitted import managed_database
from . import macys_revision, store

KEY = macys_revision.KEY
WAVE21 = store.RESEARCH / "wave21"
CAPTURE = WAVE21 / "public_evidence.json"
CAPTURE_SHA = "e9d1e0743cc7f295128ce49e65b9bf0249b357dc353867775f6f9332a020c3e7"
INDEPENDENT = WAVE21 / "moderator_refusal"
PROOF = INDEPENDENT / "decision_evidence.json"
PROOF_SHA = "ed28f8a3e3f180dc9271e2262617146f6f71342dd49e4f0815ee10b0d7373276"
PACKET_SHA = "ebb360652cb9e3e15734319419fc66066a85eb0dc4a7a7df685f0d52f108d7f8"
SNAPSHOT_SHA = "953f169897d9b9177133a7a63f44fe86eac3c1025421ed31b176cb6be84a7b54"
JUDGMENT_SHA = "762a5569ea32107221143008579753bd1522596ddfc3514679ba2aff7b2fe9a4"


def reviewed_sources():
    public = store.read(CAPTURE, CAPTURE_SHA)
    proof = store.read(PROOF, PROOF_SHA)
    packet = store.read(INDEPENDENT/"extended_input.json", PACKET_SHA)
    snapshot = store.read(INDEPENDENT/"at_issuer.json", SNAPSHOT_SHA)
    envelope = store.read(INDEPENDENT/"at_issuer_judgment.json", JUDGMENT_SHA)
    historical = store.iso(proof["decision_at"])
    reproduced = store.publish_real(packet, packet["input_sha256"], proof["decision_at"], "historical_research")
    judgment = store.judge_real(snapshot, snapshot["snapshot_sha256"], "short_term")
    store.require(reproduced == snapshot and judgment == envelope and proof["native_decision"] == judgment["card"]
                  and proof["case"] == KEY and proof["capture_at"] == public["captured_at"]
                  and proof["instrument_id"] == public["instrument_id"]
                  and proof["strict_historical_project_intake_at"] is proof["eligible_executable_quote_usd"] is None
                  and proof["price_cap_usd"] is proof["order_target"] is None
                  and judgment["card"]["decision"] == "insufficient_evidence" and judgment["card"]["execution_eligible"] is False,
                  "SUPPLEMENT_ORIGINAL_DECISION_MISMATCH")
    reddit = public["reddit_calendar"]
    publisher = snapshot["evidence"]["M_BENZINGA_PREVIEW"]["data"]
    repost = snapshot["evidence"]["M_REDDIT_CALENDAR_REPOST"]["data"]
    issuer = snapshot["evidence"]["Q3_2024_DISCLOSURE"]["data"]
    sec = public["sec_item_8_01"]
    recap = public["zacks_syndicated_post_event"]
    actual = issuer["payload"]["adjusted_diluted_eps_usd"]
    expected = publisher["payload"]["quarterly_eps_usd"]
    store.require(repost["payload"]["comment_id"] == reddit["comment_id"] and reddit["edited"] is False
                  and repost["payload"]["consensus_eps_as_labeled_usd"] == reddit["consensus_eps_as_labeled_usd"]
                  and repost["payload"]["whisper_number_usd"] == reddit["whisper_number_usd"]
                  and reddit["vendor_original_version"] is None and reddit["reported_eps_methodology"] is None
                  and issuer["source"]["accepted_at"] == sec["accepted_at_utc"]
                  and issuer["source"]["accession"] == sec["accession"]
                  and store.iso(repost["available_at"]) < store.iso(publisher["available_at"])
                  < store.iso(issuer["published_at"]) < historical < store.iso(sec["accepted_at_utc"])
                  < store.iso(recap["conservative_public_by_utc"]) < public["captured_at"]
                  and "M_ZACKS_RECAP" not in snapshot["evidence"],
                  "SUPPLEMENT_SOURCE_BOUNDARY_MISMATCH")
    return {
        "instrument_id":proof["instrument_id"], "quarter_end":public["quarter_end"],
        "historical_at":historical, "source_capture_at":store.iso(public["captured_at"]),
        "native_05_snapshot_sha256":snapshot["snapshot_sha256"], "native_01_card_id":judgment["card"]["card_id"],
        "issuer_adjusted_diluted_eps_usd":actual,
        "benzinga":{"reference_usd":expected,"difference_usd":str(Decimal(actual)-Decimal(expected)),
                    "historical_public_by":publisher["available_at"]},
        "repost":{"url":reddit["permalink"], "visible_at":repost["available_at"],
                  "labeled_estimate_usd":reddit["consensus_eps_as_labeled_usd"],
                  "whisper_usd":reddit["whisper_number_usd"],
                  "vendor_vintage_verified":False, "comparable_eps_methodology_verified":False},
        "recap":{"url":recap["url"],"conservative_public_by":recap["conservative_public_by_utc"],
                 "zacks_reported_estimate_usd":recap["zacks_reported_consensus_eps_usd"], "availability":"post_release"},
        "sec":{"url":sec["filing"],"index":sec["index"],"accepted_at":sec["accepted_at_utc"],
               "after_historical_judgment":True,"exact_public_dispatch":None},
        "strict_historical_project_intake_at":None,"executable_quote_usd":None,
    }


def revision(prior, supplement, decision_at, imported):
    card = prior["card"]
    capture_at = supplement["source_capture_at"]
    historical = supplement["historical_at"]
    store.require(card["instrument_id"] == supplement["instrument_id"]
                  and store.iso(card["historical_evidence_as_of"]) == historical
                  and card["decision"] == "insufficient_evidence" and card["execution_eligible"] is False
                  and card["buy_price_cap"] is card["valid_until"] is None
                  and prior["card"]["eps_comparison"]["difference_usd"] == supplement["benzinga"]["difference_usd"],
                  "SUPPLEMENT_PREVIOUS_SCOPE_MISMATCH")
    notes = [
        ("M-Q3-2024-ESTIMATE-REPOST", "公告前的公开转载", supplement["repost"]["url"],
         "公开评论时间早于公告。转载列出 0.07 美元预期及 0.05 美元 Earnings Whisper，原始供应商版本和口径未证。",
         supplement["repost"], supplement["repost"]["visible_at"]),
        ("M-Q3-2024-SEC-ITEM-8-01", "SEC 8-K 受理与内控反证", supplement["sec"]["url"],
         "纽约 06:58:21 SEC 受理，晚于 06:56 的历史判断。原内控报告和相关审计意见不宜继续依赖。公开分发秒未知。",
         supplement["sec"], None),
        ("M-Q3-2024-ZACKS-RECAP", "公告后 Zacks 复盘", supplement["recap"]["url"],
         "纽约 09:40 刊示的复盘比较 0.07 美元与 0.04 美元。它晚于公告和常规开盘，公告前 Zacks 原始版本未证。",
         supplement["recap"], None),
    ]
    evidence = [*prior["evidence"], *[
        {"id":evidence_id, "data":{"document_id":name,"instrument_id":card["instrument_id"],"revision":1,
                                   "available_at":imported,"effective_at":decision_at,"ingested_at":imported,
                                   "published_at":published,"source":{"url":url,"clock_basis":note},"payload":payload}}
        for evidence_id,name,url,note,payload,published in notes
    ]]
    prior_id = card["card_id"]
    snapshot = {"publisher":"05", "prior_snapshot_sha256":card["snapshot_sha256"], "as_of":decision_at,
                "portal_received_at":imported, "evidence_supplement":supplement, "evidence":evidence}
    card = {**card, "decision_at":decision_at,"snapshot_sha256":store.digest(snapshot),
            "reason_codes":["NO_VERIFIED_PRE_RELEASE_EPS_CONSENSUS","NO_POINT_IN_TIME_EXECUTABLE_QUOTE"],
            "evidence_ids":{row["data"]["document_id"]:row["id"] for row in evidence},
            "supporting_evidence":[
                "发行人公布调整后摊薄 EPS 0.04 美元。相对 Benzinga 公告前预告 0.03 美元，差额 +0.01 美元。"
            ],
            "counter_evidence":[*card["counter_evidence"],
                "公告前的公开转载列出 0.07 美元预期和 0.05 美元 Earnings Whisper；供应商原版和可比口径未证。",
                "SEC 8-K 受理 06:58:21 EST，晚于原 06:56 EST 历史判断。内控报告事项作为补充反证保留。",
                "Zacks 的 0.07 美元比较在公告后复盘，日线 14.90 美元仅作事后观察。"
            ],
            "evidence_supplement":supplement,"execution_eligible":False,"executable_quote_usd":None,
            "buy_price_cap":None,"case_buy_price_cap":None,"valid_until":None,
            "analysis_target":None,"order_target":None}
    card.pop("card_id")
    card["card_id"] = store.digest(card)
    return {**prior, "card":card,"evidence":evidence, "source_capture_at":capture_at,
            "source_capture_kind":"reviewed_public_counterevidence",
            "source_artifact":str(PROOF.relative_to(store.PROJECT)),
            "snapshot_artifact":str((INDEPENDENT/"at_issuer.json").relative_to(store.PROJECT)),
            "revision_source_sha256":PROOF_SHA,
            "change":{"action":"revise","supersedes":prior_id,"replacement":card["card_id"],"effective_at":decision_at}}


def reviewed_previous(row):
    original, = (item for item in store.intake_real() if item["card"]["card_id"] == macys_revision.PRIOR_ID)
    comparison, source_capture = macys_revision.checked_sources(original)
    previous = {key:value for key,value in row.items() if key != "portal_imported_at"}
    verified, _ = macys_revision.make_revision(original, comparison, previous["card"]["decision_at"], source_capture)
    store.require(previous == verified, "SUPPLEMENT_PREVIOUS_REVISION_MISMATCH")
    return previous


def verify_record(previous, previous_import, supplement, record, imported):
    decision = record["card"]["decision_at"]
    store.require(previous_import < decision <= imported and supplement["source_capture_at"] <= decision,
                  "SUPPLEMENT_RECEIPT_CLOCK_CONFLICT")
    store.require(record == revision(previous, supplement, decision, imported), "SUPPLEMENT_STORED_RECEIPT_MISMATCH")


def verify_visible_supplement(timeline):
    """Authenticate the reviewed fourth Macy's revision independently of the row digest."""
    try:
        store.require(len(timeline) == 4, "SUPPLEMENT_REVISION_NOT_REVIEWED")
        predecessor, current = timeline[-2:]
        store.require(current["revision_source_sha256"] == PROOF_SHA, "SUPPLEMENT_SOURCE_SEAL_MISMATCH")
        saved = {key:value for key,value in current.items() if key != "portal_imported_at"}
        verify_record(reviewed_previous(predecessor), predecessor["portal_imported_at"], reviewed_sources(),
                      saved, current["portal_imported_at"])
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise ValueError("OPPORTUNITY_INTEGRITY_MISMATCH") from error


def append(path):
    store.require(path.is_file(), "SUPPLEMENT_REQUIRES_MANAGED_OPPORTUNITIES")
    supplement = reviewed_sources()
    with closing(store.connect(path, "rw")) as db, db:
        db.execute("BEGIN IMMEDIATE")
        timeline = [store.verified_row(row) for row in db.execute(
            "SELECT * FROM opportunity_version WHERE scope=? AND key=? ORDER BY decision_time", ("historical", KEY))]
        store.require(len(timeline) in (3,4), "SUPPLEMENT_REQUIRES_VERIFIED_ORIGINAL_REVISION")
        predecessor = timeline[2]
        previous = reviewed_previous(predecessor)
        if len(timeline) == 4:
            saved = dict(timeline[3])
            imported = saved.pop("portal_imported_at")
            verify_record(previous, predecessor["portal_imported_at"], supplement, saved, imported)
            return {"inserted":0,"portal_imported_at":imported,"record":saved}
        decision, imported = store.now(), store.now()
        store.require(predecessor["portal_imported_at"] < decision <= imported
                      and supplement["source_capture_at"] <= decision, "SUPPLEMENT_RECEIPT_CLOCK_CONFLICT")
        record = revision(previous, supplement, decision, imported)
        db.execute("INSERT INTO opportunity_version VALUES(?,?,?,?,?,?,?)",
                   (record["card"]["card_id"],"historical",KEY,decision,imported,store.digest(record),
                    json.dumps(record,ensure_ascii=False,sort_keys=True)))
    return {"inserted":1,"portal_imported_at":imported,"record":record}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, required=True)
    args = parser.parse_args()
    try:
        path = managed_database(args.state_dir, "opportunities.sqlite3")
        result = append(path)
    except (OSError, ValueError, KeyError, sqlite3.Error) as error:
        print(json.dumps({"status":"REJECTED","reason":str(error)}, ensure_ascii=False))
        raise SystemExit(2)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
