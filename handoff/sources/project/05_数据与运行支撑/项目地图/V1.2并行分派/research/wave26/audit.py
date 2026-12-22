"""Check AMTX source facts and run both original 02 entry points in isolation."""
from contextlib import closing
import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from email.utils import parsedate_to_datetime
import gzip
from hashlib import file_digest, sha256
import json
from pathlib import Path
import re
import shutil
import sqlite3
from statistics import median
import subprocess
import sys
from zipfile import ZipFile

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parents[1]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
DATA = PROJECT / "因子研究与量化选股/研究数据"
PROVIDER = DATA / "Sharadar全历史_2026-12-01"
ORIGINAL = LANES / "research/wave17/amtx_managed_case.json"
STATE = LANES / "research/wave17/moderator_canonical/state"
SEC_ZIP = DATA / "云端归档_2026-11-30/staging_raw/submissions.zip"
CALENDAR = DATA / "纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz"
SELECTION = LANES / "selection/selection.py"
SECURITY = "SHARADAR:198722"
CUSIP = "00770K202"


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def write(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + "\n")


def stamp(time):
    return datetime.fromisoformat(time)


def z(time):
    return time.isoformat().replace("+00:00", "Z")


def body_hash(body):
    return sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def markets(card, sources):
    tk, prices, actions = (PROVIDER / "clean" / name for name in
                           ("tickers.parquet", "stocks.parquet", "actions.parquet"))
    sources.update((tk, prices, actions, CALENDAR))
    identity, = pq.read_table(tk, filters=[("table","=","stocks"),("permaticker","=","198722")]).to_pylist()
    assert (identity["ticker"], identity["exchange"], identity["category"]) == ("AMTX","NASDAQ","Domestic Common Stock")
    assert CUSIP in identity["cusips"].split() and "CIK=0000738214" in identity["secfilings"]
    neighbors = pq.read_table(actions, filters=[("ticker","=","AMTX"),("date",">=","2021-06-14"),("date","<=","2021-07-01")])
    assert not neighbors.num_rows
    wanted = {"2021-06-25","2021-06-28","2021-06-30","2021-07-01"}
    with gzip.open(CALENDAR, "rt", newline="") as stream:
        sessions = {row["session_date"]:row for row in csv.DictReader(stream) if row["session_date"] in wanted}
    close = stamp(sessions["2021-06-30"]["close"])
    assert stamp(card["decision_at"]) - close == timedelta(seconds=1)
    assert stamp(sessions["2021-07-01"]["open"]) == stamp("2021-07-01T13:30:00Z")
    rows = pq.read_table(prices, filters=[("ticker","=","AMTX"),("date",">=","2021-06-14"),("date","<=","2021-07-01")]).to_pylist()
    by_date = {row["date"]:row for row in rows}
    assert len(rows) == len(by_date) == 14 and all(Decimal(r["volume"])>0 for r in rows)
    assert by_date["2021-07-01"]["open"] == "11.24" and by_date["2021-06-30"]["closeunadj"] == "11.17"
    def volume(date):
        return Decimal(by_date[date]["volume"])
    prior = median([volume(d) for d in by_date if d<"2021-06-25"])
    assert int(volume("2021-06-25")) == 3_966_676 and prior > 0
    return {
        "identity":{"permanent_security_id":SECURITY,"ticker":"AMTX","listing_mic":"XNAS",
                    "issuer_CIK":"0000738214","common_cusip":CUSIP,
                    "2021_security_identity_reconstructed":True,"contemporaneous_project_eligibility":None},
        "sessions":sessions,"decision_after_regular_close_seconds":1,
        "ref_prices_are_daily_snapshot_only":True,"day_lastupdated_is_not_project_intake":True,
        "daily_rows":[by_date[day] for day in sorted(by_date)],
        "rebalance_20210625_total_daily_share_volume":int(volume("2021-06-25")),
        "pre_rebalance_20210614_through_20210624_median_daily_volume":int(prior),
        "rebalance_daily_volume_over_prior_median":str(volume("2021-06-25")/prior),
        "case_specific_passive_flow":None,"case_specific_closing_cross_price_and_size":None,
        "action_rows_in_window":0,"signal_reference_quote":None,"project_received_2021_quote_at":None,
        "executable_qty":None,
    }


def official(card, market, sources):
    capture, headers = (HERE/name for name in ("public_capture.json","final_archive_headers.json"))
    listing = HERE/"public/ftse_final_web_archive.pdf"
    bulletin = HERE/"public/nasdaq_bulletin.html"
    sources.update((capture,headers,listing,bulletin,HERE/"public/ftse_lockdown.pdf",HERE/"public/ftse_correction.pdf"))
    meta = read(capture)
    headers = read(headers)
    archive = meta["ftse_final_web_archive.pdf"]
    assert archive["http_status"] == headers["status"] == 200
    assert archive["resolved_url"] == headers["resolved_url"] and archive["sha256"] == headers["content_sha256"] == digest(listing)
    capture_at = parsedate_to_datetime(headers["memento_datetime"])
    origin_modified = parsedate_to_datetime(headers["original_last_modified"])
    decision = stamp(card["decision_at"])
    assert stamp("2021-06-25T20:00:00Z") < origin_modified < capture_at < decision
    assert capture_at == datetime.strptime(re.search(r"/web/(\d{14})id_", archive["resolved_url"])[1],
                                           "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
    argv = ["pdftotext","-layout",str(listing),"-"]
    listing_text = subprocess.run(argv, text=True, check=True, capture_output=True, timeout=20).stdout
    lines = listing_text.splitlines()
    hits = [line for line in lines if re.search(r"\bAEMETIS\s+AMTX\s*$", line)]
    assert len(hits)==1 and "Membership list" in listing_text and "Russell 3000" in listing_text
    assert any("June 28, 2021" in line for line in lines)
    assert re.search(r"Russell 3000[^\n]+Index",listing_text)
    assert "Nasdaq stops accepting entry of Limit-On-Close orders" in bulletin.read_text()
    sec_name = "CIK0000738214.json"
    with ZipFile(SEC_ZIP) as handle:
        sec_raw = handle.read(sec_name)
    sec = json.loads(sec_raw)["filings"]["recent"]
    by_accession = {}
    for a in ("0001172661-21-001376","0001654954-21-006815","0001654954-21-008793","0001654954-21-008797"):
        i = sec["accessionNumber"].index(a)
        by_accession[a] = {"accepted_at":z(stamp(sec["acceptanceDateTime"][i])),"form":sec["form"][i],
                           "document":sec["primaryDocument"][i]}
    assert by_accession["0001172661-21-001376"]["accepted_at"] == "2021-05-24T20:49:24Z"
    assert by_accession["0001654954-21-006815"]["accepted_at"] == "2021-06-14T12:37:38Z"
    assert stamp(by_accession["0001654954-21-008797"]["accepted_at"])>decision
    return {
        "final_russell_3000_membership":True,"effective_at":z(stamp(market["sessions"]["2021-06-28"]["open"])),
        "effective_at_basis":"dated final Russell membership list and new session opening per FTSE schedule",
        "available_by_external_archive_at":z(capture_at),"origin_file_last_modified_header":z(origin_modified),
        "actual_project_archival_at":archive["observed_at"],"historical_project_received_at":None,
        "first_universal_publication_at":None,"membership_row":"AEMETIS AMTX",
        "full_archive_url":archive["resolved_url"],"membership_pdf_sha256":archive["sha256"],
        "archive_text_command":{"argv":argv,"exit":0},
        "ftse_public_schedule_url":"https://www.lseg.com/en/media-centre/press-releases/ftse-russell/2021/ftse-russell-begins-33rd-annual-russell-us-indexes-reconstitution",
        "same_stock_issuer_preliminary_distribution":{
            "publicly_displayed_minute_utc":"2021-06-15T12:00Z","clock_precision":"minute",
            "url":"https://www.globenewswire.com/fr/news-release/2021/06/15/2247230/0/en/Aemetis-Selected-to-Join-Russell-3000-Index-on-June-28th.html",
            "historical_project_received_at":None,"first_publication_in_all_channels":None,
            "local_original_body_available":False},
        "nasdaq_20210625_public_aggregate_cross_volume":"2.37 billion shares across names",
        "nasdaq_aggregate_url":"https://www.nasdaq.com/press-release/18th-consecutive-nasdaq-closing-cross-sets-record-for-number-of-shares-traded-during",
        "late_fund_snapshot_shares":299406,"late_fund_snapshot_public_at":"2021-08-26T13:46:49Z",
        "late_fund_source":"https://www.sec.gov/Archives/edgar/data/1100663/000175272421186186/NPORT_0BL5_9479999109.htm",
        "sec_identity_13g_url":"https://www.sec.gov/Archives/edgar/data/1541901/000117266121001376/encompass-amtx051321.htm",
        "sec_8k_url":"https://www.sec.gov/Archives/edgar/data/738214/000165495421006815/amtx_8k.htm",
        "sec_submissions_path":str(SEC_ZIP),"sec_submissions_member":sec_name,"sec_member_sha256":sha256(sec_raw).hexdigest(),
        "sec_acceptances":by_accession,
        "final_separate_microcap_membership":None,"passive_flow_at_decision":None,
    }


def native(output, original, supplement):
    card = original["card"]
    linked = original["originating_02_research_target"]
    target_path = PROJECT/linked["target_file"]["path"]
    assert digest(target_path) == linked["target_file"]["sha256"]
    target = read(target_path)
    seat, = [row for row in target["target"]["positions"] if row["security_id"] == SECURITY]
    assert target["target_id"] == linked["target_id"] == body_hash(target["target"])
    assert (seat["rank"], seat["target_weight"], seat["score"]) == (6, "0.1", linked["score"])
    assert stamp(target["target"]["decision_at"]) == stamp(card["decision_at"])
    saved_db = STATE/"feedback_receipts.sqlite3"
    source_policy = STATE/"policies.sqlite3"
    archived = output/"archived"
    fresh = output/"fresh"
    archived.mkdir()
    fresh.mkdir()
    local = archived/saved_db.name
    shutil.copyfile(saved_db,local)
    shutil.copyfile(source_policy,archived/source_policy.name)
    preserved = digest(saved_db)
    with closing(sqlite3.connect(saved_db.as_uri()+"?mode=ro&immutable=1",uri=True)) as db:
        receipts = [json.loads(row[0]) for row in db.execute(
                    "SELECT body FROM portal_records WHERE kind='01_research_annotation'")]
    old, = (row for row in receipts if row["case_id"]==original["case_id"])
    assert len(receipts) == 2 and old["received_at"] == "2026-12-07T18:10:49.547032Z"
    commands = []

    def run(label, argv, *, reason=None, cwd=PORTAL):
        args = [sys.executable,"-B",*map(str,argv)]
        proc = subprocess.run(args,cwd=cwd,text=True,capture_output=True,timeout=60)
        expected = 2 if reason else 0
        assert proc.returncode == expected, (label,proc.returncode,proc.stdout,proc.stderr)
        body = json.loads(proc.stdout)
        if reason:
            assert body["reason"] == reason, (label,body)
        commands.append({"label":label,"argv":args,"cwd":str(cwd),"exit_code":expected,"body":body,"stderr":proc.stderr})
        return body

    def lookup(label, state_dir, cutoff, reason=None):
        return run(label,("-m","domains.historical_performance.feedback","--state-dir",state_dir,
                          "read-research","--receipt-id",old["receipt_id"],"--as-of",cutoff),reason=reason)

    def receive(label, state_dir, card_id, reason=None):
        return run(label,("-m","domains.historical_performance.feedback","--state-dir",state_dir,
                          "receive-research","--case-id",old["case_id"],"--card-id",card_id,
                          "--target-id",target["target_id"]),reason=reason)

    no_receipt = "RESEARCH_RECEIPT_NOT_VISIBLE"
    lookup("true_historical_cutoff_archived",archived,card["decision_at"],no_receipt)
    lookup("before_first_archived_receipt",archived,z(stamp(old["received_at"])-timedelta(microseconds=1)),no_receipt)
    assert lookup("first_archived_receipt",archived,old["received_at"]) == old
    assert receive("archived_duplicate",archived,card["card_id"]) == old
    lookup("future_cutoff",archived,z(datetime.now(timezone.utc)+timedelta(days=1)),
           "RESEARCH_RECEIPT_CUTOFF_IN_FUTURE")
    lookup("fresh_before_native_receive",fresh,card["decision_at"],no_receipt)
    received = receive("fresh_now_native_research_intake",fresh,card["card_id"])
    assert received["receipt_id"] == old["receipt_id"] and received["received_at"]>old["received_at"]
    first = stamp(received["received_at"])
    lookup("microsecond_before_fresh_receive",fresh,z(first-timedelta(microseconds=1)),no_receipt)
    assert lookup("exact_fresh_receive_new_process",fresh,received["received_at"]) == received
    db = fresh/saved_db.name
    after_first = digest(db)
    assert receive("fresh_duplicate_keeps_first_receive",fresh,card["card_id"]) == received
    receive("unregistered_supplement_card",fresh,supplement["card_id"],"RESEARCH_CARD_BINDING_MISMATCH")
    assert digest(db)==after_first and digest(saved_db)==digest(local)==preserved
    for label, envelope in (("original_research_rejected_at_analysis_gate",ORIGINAL),
                            ("supplement_rejected_at_analysis_gate",output/"supplement_envelope.json")):
        run(label,(SELECTION,"--judgment-card",envelope,"--admission-id","amtx-202106-research"),
            reason="ANNOTATION_OR_UNQUALIFIED_CARD",cwd=PROJECT)
    score_probe = """
import json
import sys
sys.path.insert(0, sys.argv[1])
import selection
receipt, target = next((r,t) for r,t in selection.build_candidates() if r["batch_id"] == sys.argv[2])
seat = next(r for r in target["target"]["positions"] if r["security_id"] == sys.argv[3])
print(json.dumps({"target_id":target["target_id"],"receipt":receipt,"seat":seat}))
"""
    replay = run("frozen_native_02_same_security_and_cutoff",("-c",score_probe,SELECTION.parent,linked["batch_id"],SECURITY),
                 cwd=PROJECT)
    assert replay["target_id"] == target["target_id"] and replay["seat"] == seat
    assert stamp(replay["receipt"]["decision_at"]) == stamp(card["decision_at"])
    for actual in (old,received):
        assert actual["status"]=="RESEARCH_EVIDENCE_ACCEPTED" and actual["analysis_eligibility"]["status"]=="NO_ANALYSIS_TARGET"
        assert all(actual[key] is None for key in ("historical_project_ingestion_at","analysis_target","order_target"))
        assert actual["order_authorization"] is False
    from domains.user_config.store import ACCOUNT, SimulationPolicies
    with closing(sqlite3.connect((archived/source_policy.name).as_uri()+"?mode=ro&immutable=1",uri=True)) as db:
        records = SimulationPolicies.read_owner(db,"config",ACCOUNT)
    policies = {strategy:SimulationPolicies.state_for(records,strategy,card["decision_at"])["effective_status"]
                for strategy in ("value","short_term","combined")}
    assert set(policies.values())=={"missing"}
    assert digest(archived/source_policy.name)==digest(source_policy)
    write(output/"original_persistent_receipt.json",old)
    write(output/"isolated_native_receipt.json",received)
    assert "MISSING_FINAL_ISSUER_INDEX_EVENT" in old["analysis_eligibility"]["reasons"]
    return {"commands":commands,"target_id":target["target_id"],"target_position":seat,
            "actual_historical_project_intake_at":None,"policy_state_at_decision":policies,
            "archived_source_and_copy_same_sha256":preserved,"isolated_receipt_db_sha256":after_first,
            "formal_analysis_targets":0,"orders":0}


def audit(output):
    original = read(ORIGINAL)
    linked = original["originating_02_research_target"]
    assert original["card"]["card_id"] == "67fcaae5006f8dc80282285fb39371734b727a9e48af4e648204a964b2bca8d7"
    sources = {ORIGINAL,PROVIDER/"DATA_HANDOFF.md",PROVIDER/"field_dictionary.csv",HERE/"close_requirements.json",
               LANES/"research/wave16/sources.json",LANES/"research/wave23/run_005/matrix.json",
               PROJECT/linked["target_file"]["path"],PROJECT/linked["score_receipts"]["path"],
               SELECTION,SELECTION.with_name("judgment_target.py"),SELECTION.with_name("policy.json"),
               STATE/"feedback_receipts.sqlite3",STATE/"policies.sqlite3",
               PORTAL/"domains/historical_performance/feedback.py",PORTAL/"domains/historical_performance/research_registration.py"}
    market = markets(original["card"],sources)
    facts = official(original["card"],market,sources)
    observed = z(datetime.now(timezone.utc))
    card = {k:v for k,v in original["card"].items() if k!="card_id"}
    card.update({"final_issuer_index_membership_at_cutoff":True,"evidence_recorded_at":observed,
                 "support":[*card["support"], "The June 28 FTSE Russell 3000 membership list includes AMTX. The original-domain PDF was archived before the original 02 cutoff."],
                 "counter_evidence":[card["counter_evidence"][0],
                                     "The final membership list supplies no AMTX-attributable passive flow or firm offer. Separate commercial disclosures and the event already taking effect constrain attribution."],
                 "archive_scope":"new_local_research_supplement_only",
                 "supersedes_in_official_card_store":None,
                 "parent_card_id":original["card"]["card_id"],"source_final_membership_sha256":facts["membership_pdf_sha256"]})
    card["card_id"] = body_hash(card)
    write(output/"supplement_envelope.json",{"card":card,"source_evidence":facts})
    protected = {str(path):digest(path) for path in sorted(sources)}
    result = native(output,original,card)
    assert all(digest(Path(path))==checksum for path,checksum in protected.items())
    write(output/"audit.json",{"case_id":original["case_id"],"wave26_verified_at":observed,
                               "source_facts":facts,"market":market,"original_native_result":result,"input_sha256":protected})
    print(f"Verified final AMTX list, {len(result['commands'])} original CLI calls and 14 daily rows")


if __name__ == "__main__":
    leaf, = sys.argv[1:]
    assert leaf not in {"", ".", ".."} and Path(leaf).name==leaf
    sys.path.insert(0,str(PORTAL))
    destination = HERE/leaf
    destination.mkdir()
    audit(destination)
