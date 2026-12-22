"""Bind one genuine public MARA research card to one original licensed 02 score decision."""
import argparse
from datetime import datetime, timezone
from hashlib import sha256
from html.parser import HTMLParser
import json
from pathlib import Path
import sys
from zipfile import ZipFile

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
RESEARCH = HERE.parent
MAP = HERE.parents[2]
PROJECT = HERE.parents[4]
SELECTION = RESEARCH.parent / "selection"
TICKERS = PROJECT / "因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01/clean/tickers.parquet"
LICENSE = PROJECT / "因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2/修正与框架交接.md"
OPENS = MAP / "V1.2中控联调/historical_open_coverage.json"
CASE_FILE = HERE / "mara_case.json"
sys.path.insert(0, str(RESEARCH))
from real_handoff import SEC, digest, p1, stamp

SCORE_SECURITY = "SHARADAR:192581"
CARD_SECURITY = "SEC-CIK:0001507605:COMMON"
TARGET_FILE = SELECTION / "candidates/Mom12m-202105.json"
TARGET_SHA = "cb8781c965f63578e296a52c8741aceab6ee6e6ca301bb2028c4a499559f4e62"
PUB = {
    "mara_issuer_release.html": (
        "https://ir.mara.com/news-events/press-releases/detail/1240/marathon-reports-first-quarter-2021-results",
        "1f5f3ca4b9e155fc01c3a3cebe04361b9a016ba8380293f11f1d8eacf5af014b",
    ),
    "mara_issuer_10qa.html": (
        "https://ir.mara.com/sec-filings/all-sec-filings/content/0001493152-21-011136/form10-qa.htm",
        "702bb87bf6f4c8bbaeaeb721e0e98b14b2e06ef49bdbf3f47f0c8120c83d4c4e",
    ),
    "mara_june_update.html": (
        "https://ir.mara.com/news-events/press-releases/detail/1245/marathon-digital-holdings-announces-bitcoin-production-and-mining-operation-updates-for-may-2021",
        "a8ff9e751ba8b780bf993638a21efa9e2c34a6347dbbf27607d107b3d57550b4",
    ),
}


class Text(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = []

    def handle_data(self, data):
        self.parts.append(data)


def byte_sha(raw):
    return sha256(raw).hexdigest()


def file_sha(path):
    return byte_sha(path.read_bytes())


def project_reference(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": file_sha(path)}


def source_reference(name, anchors, submitted, evidence_at, kind, ingest):
    url, expected = PUB[name]
    raw = (HERE / name).read_bytes()
    p1.require(byte_sha(raw) == expected, "PUBLIC_SOURCE_HASH_MISMATCH")
    parser = Text()
    parser.feed(raw.decode())
    text = " ".join(" ".join(parser.parts).split())
    p1.require(all(anchor in text for anchor in anchors), "PUBLIC_SOURCE_ANCHOR_UNCONFIRMED")
    return {
        "id": kind, "data": {
            "document_id": "mara_" + kind, "revision": 1, "published_at": submitted, "available_at": evidence_at,
            "effective_at": evidence_at, "ingested_at": ingest,
            "path": str((HERE / name).relative_to(PROJECT)), "sha256": expected, "url": url,
        },
    }


def build(ingest):
    source = json.loads(TARGET_FILE.read_bytes())
    target = source["target"]
    p1.require(file_sha(TARGET_FILE) == TARGET_SHA and source["target_id"] == digest(target),
               "ORIGINAL_02_TARGET_HASH_MISMATCH")
    selected, = [row for row in target["positions"] if row["security_id"] == SCORE_SECURITY]
    p1.require(selected["rank"] == 1 and selected["score"] == "1" and target["scope"] == "historical_research_only",
               "ORIGINAL_MARA_SCORE_ATTACHMENT_MISMATCH")
    score_receipts = SELECTION / "candidates/receipts.json"
    score, = [row for row in json.loads(score_receipts.read_bytes()) if row["batch_id"] == target["batch_id"]]
    decision = stamp(datetime.fromisoformat(target["decision_at"]))
    p1.require(score["bindings"] == target["bindings"] and score["decision_at"] == target["decision_at"]
               and score["batch_status"] == "COMPLETE_NONEMPTY", "ORIGINAL_02_SCORE_RECEIPT_MISMATCH")

    records = pq.read_table(
        TICKERS, columns=["permaticker", "ticker", "exchange", "category", "secfilings"],
        filters=[("permaticker", "==", "192581")],
    ).to_pylist()
    identity = {(r["ticker"], r["exchange"], r["category"], r["secfilings"]) for r in records}
    p1.require(len(identity) == 1, "AMBIGUOUS_MARA_VENDOR_ID")
    ticker, market, category, sec_url = identity.pop()
    p1.require((ticker, market, category) == ("MARA", "NASDAQ", "Domestic Common Stock")
               and sec_url.endswith("CIK=0001507605"), "MARA_VENDOR_CLASS_OR_CIK_MISMATCH")
    with ZipFile(SEC / "submissions.zip") as archive:
        raw = archive.read("CIK0001507605.json")
    filings = json.loads(raw)["filings"]["recent"]
    num_original = filings["accessionNumber"].index("0001493152-21-010910")
    num_amended = filings["accessionNumber"].index("0001493152-21-011136")
    filed, amended = (stamp(datetime.fromisoformat(filings["acceptanceDateTime"][i]))
                      for i in (num_original, num_amended))
    p1.require((filed, amended) == ("2021-05-10T21:30:55Z", "2021-05-12T20:31:02Z"),
               "SEC_LOCAL_ARCHIVE_CLOCK_MISMATCH")
    release = source_reference(
        "mara_issuer_release.html", ("$9.2 million", "$132 million", "$83.4 million"),
        "2021-05-10T20:00:00Z", "2021-05-10T20:01:00Z", "issuer_q1", ingest,
    )
    amendment = source_reference(
        "mara_issuer_10qa.html", ("Common Stock MARA The Nasdaq Capital Market", "furnish Exhibit 101"),
        amended, amended, "edgar_amendment_and_class", ingest,
    )
    later = source_reference(
        "mara_june_update.html", ("June 02, 2021", "36,857"), "2021-06-02T12:00:00Z",
        "2021-06-03T04:00:00Z", "later_production_update", ingest,
    )

    evidence = (release, amendment, later)
    visible = []
    for row in evidence:
        try:
            visible.append(p1.evidence_at([row], decision, "historical_research"))
        except p1.Rejection as exc:
            if str(exc) != "EVIDENCE_UNAVAILABLE":
                raise
    p1.require(visible == [release["id"], amendment["id"]], "PUBLIC_EVIDENCE_PIT_MISMATCH")
    price, = [row for row in json.loads(OPENS.read_bytes())["observations"]
              if row["target_id"] == source["target_id"] and row["security_id"] == SCORE_SECURITY]
    p1.require(price["source_target_sha256"] == TARGET_SHA and price["quote_state"] == "RESEARCH_OPEN_OBSERVED"
               and price["observed_price_basis"] == "supplier_snapshot_split_adjusted"
               and price["unadjusted_execution_price"] is None, "LATER_OPEN_RESEARCH_BINDING_MISMATCH")
    card = {
        "publisher": "01", "purpose": "bounded_public_historical_research", "path": "value",
        "decision": "research_observation_only", "decision_at": decision, "instrument_id": CARD_SECURITY,
        "licensed_score_security_id": SCORE_SECURITY, "symbol": ticker, "listing_mic": "XNAS", "currency": "USD",
        "security_class": "common_stock", "evidence_ids": visible,
        "supporting_evidence": ["Reported Q1 revenue rose from approximately 0.592M USD to 9.2M USD."],
        "counter_evidence": ["The roughly 132M USD unrealized gain exceeded the roughly 83.4M USD GAAP net income.",
                             "Reported results depend on material exposure to Bitcoin fair value."],
        "invalidation_rule": "Reassess upon material filing, period change or any source correction.",
        "observed_period_end": "2021-03-31", "execution_eligible": False,
        "valid_until": None, "buy_price_cap": None, "executable_quote_usd": None, "order_target": None,
    }
    card["card_id"] = digest(card)
    return {
        "card": card, "research_material_archived_at": ingest, "contemporaneous_project_ingestion": None,
        "archival_evidence": evidence, "originating_02_research_target": {
            "target_id": source["target_id"], "target_file": project_reference(TARGET_FILE),
            "score_receipts": project_reference(score_receipts), "batch_id": target["batch_id"],
            "original_decision_at": decision, "target_session_open_at": stamp(datetime.fromisoformat(target["earliest_execution_at"])),
            "target_session_close_at": stamp(datetime.fromisoformat(target["expires_at"])),
            "rank": selected["rank"], "score": selected["score"], "original_weight": selected["target_weight"],
        },
        "same_class_binding": {
            "cik": "0001507605", "symbol": ticker, "listing_venue": market, "common_class": category,
            "vendor_master": str(TICKERS.relative_to(PROJECT)), "published_issuer_class_source": amendment["id"],
            "local_sec_submissions_sha256": byte_sha(raw), "local_sec_original_accepted_at": filed,
            "local_sec_amendment_accepted_at": amended,
        },
        "license": {**project_reference(LICENSE), "permitted_scope": "existing_local_historical_research",
                    "executable_market_data_entitlement": None, "production_use": None},
        "later_price_reference": {
            "binding": project_reference(OPENS), "basis": price["observed_price_basis"],
            "observable_date": price["session_date"], "metric_purpose": "retrospective_open_only",
            "unadjusted_execution_price": None, "intraday_available_size": None,
        },
        "verified_analysis_dependencies": {},
    }


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("mode", choices=("freeze", "replay"))
    mode = args.parse_args().mode
    if mode == "freeze":
        ingest = stamp(datetime.now(timezone.utc))
        with CASE_FILE.open("x") as out:
            out.write(json.dumps(build(ingest), indent=2, ensure_ascii=False)+"\n")
        print(file_sha(CASE_FILE))
    else:
        print(json.dumps(build(json.loads(CASE_FILE.read_text())["research_material_archived_at"]),
                         indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
