"""Reproduce the sealed ETF estimate and exercise the 04 CLI and loopback HTTP."""
from argparse import ArgumentParser
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import file_digest
import json
import re
import select
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import urlopen

from run_candidate import HERE, PORTAL, PROJECT, load_candidate


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_bytes())


ENV_PYTHON = [sys.executable, "-B"]
CASE = "spy-etf-close-20210730"
API = "/api/asset-research-preview"
PAGE = "/apps/web/asset-research-preview"
CANDIDATE = str(HERE/"run_candidate.py")
INJECTION = """
import sys
from unittest.mock import patch
sys.path.insert(0, sys.argv.pop(1))
mode = sys.argv.pop(1)
from run_candidate import load_candidate
load_candidate()
from domains.historical_performance import asset_research, etf_close_preview as module

if mode == 'adjusted':
    original = module.create_marks
    def control(window, rows):
        marks = original(window, rows)
        marks[0] = dict(marks[0], price=rows[window[0][:10]]['closeadj'],
                        price_basis='total_return_adjusted_close')
        return marks
    name = 'create_marks'
else:
    original = module.validate_marks
    def control(window, marks, rows, checkpoints):
        return original(window, marks, rows, (dict(checkpoints[0], positions={}), checkpoints[1]))
    name = 'validate_marks'

with patch.object(module,name,control):
    asset_research.main()
"""


def cli(state, op, *, case=CASE, at=None, injection=None):
    entry = ENV_PYTHON+[CANDIDATE, "cli"] if injection is None else ENV_PYTHON+[
        "-c", INJECTION, str(HERE), injection]
    tail = ["--state-dir", str(state), op, "--case", case]
    if at is not None:
        tail += ["--decision-at", at]
    run = subprocess.run(entry+tail, cwd=PROJECT, capture_output=True, text=True, timeout=30)
    if not run.stdout:
        raise RuntimeError(run.stderr)
    return run.returncode, json.loads(run.stdout)


@contextmanager
def portal(state):
    args = ENV_PYTHON+[CANDIDATE,"portal","--state-dir",str(state),"--port","0","--asset-research-preview"]
    with subprocess.Popen(args, cwd=PROJECT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as proc:
        try:
            assert select.select([proc.stdout], [], [], 12)[0], "Portal did not announce loopback listener"
            match = re.search(r"http://127\.0\.0\.1:\d+",proc.stdout.readline())
            assert match, "Portal announced no loopback URL"
            yield match.group()
        finally:
            proc.terminate()
            _, errors = proc.communicate(timeout=10)
            if proc.returncode not in (-15, 0):
                raise RuntimeError(errors)


def request(base, path, *, case=CASE, at):
    url = base+path+"?"+urlencode({"case":case,"decision_at":at})
    try:
        with urlopen(url,timeout=20) as response:
            raw = response.read().decode()
            return response.status, json.loads(raw) if path==API else raw
    except HTTPError as error:
        return error.code, json.load(error)


def audit_local_source():
    from domains.historical_performance import etf_close_preview as etf
    sys.path.insert(0, str(HERE.parents[1]/"assets/wave12"))
    from verify_spy_20230822 import raw_spy_rows

    review, book, (prior, settle, liquidate), _, _, calendar = etf.collect()
    raw_manifest = read(PROJECT/review["received"]["path"])["evidence"]["known_vendor_receipts"]["funds"]
    raw = PROJECT/raw_manifest["path"]
    assert sha(raw)==raw_manifest["sha256"]
    dates = {cut[:10] for cut in review["window"]}
    raw_rows = raw_spy_rows(raw,dates)
    assert len(raw_rows)==2 and {
        r["date"]:{key:r[key] for key in etf.FUND_COLUMNS} for r in raw_rows
    }==etf.funds_days(review["funds"],sorted(dates))
    raw_by_date = {r["date"]:r for r in raw_rows}
    assert book["events"][7:]==[prior,settle,liquidate]
    accrue_at = book["events"][4]
    accrual, = accrue_at["dividend_postings"]
    assert accrue_at["as_of"]<prior["as_of"] and accrual["stage"]=="accrue"
    payment, = settle["dividend_postings"]
    assert accrual["event_id"]==payment["event_id"]
    assert Decimal(accrual["receivable_change"])==Decimal(prior["cash_receivables_total"])
    modeled = [
        Decimal(raw_by_date[cut[:10]]["closeunadj"])*Decimal(event["positions"][etf.FUND])
        + Decimal(event["cash"])+Decimal(event["cash_receivables_total"])
        for cut, event in zip(review["window"],(prior,settle),strict=True)
    ]
    assert modeled[1]==Decimal(settle["nav_exact"])
    return {
        "raw_zip_sha256":raw_manifest["sha256"],"archive_received_at":raw_manifest["completed_at"],
        "matched_raw_normalized_sessions":sorted(dates),"xnas_cross_check_sha256":calendar,
        "arca_archive_sha256":review["nyse_arca"]["calendar_archive"]["sha256"],
        "hand_calculated_nav_usd":[etf.money(point) for point in modeled],
        "pre_liquidation_fee_to_date_usd":settle["fees_to_date"],
        "post_liquidation_fee_to_date_usd":liquidate["fees_to_date"],
        "post_liquidation_nav_usd":etf.money(Decimal(liquidate["nav_exact"])),
        "dividend_event_id":payment["event_id"],"dividend_cash_rounding_usd":payment["rounding_delta"],
        "dividend_model_ex_at":accrue_at["as_of"],"dividend_model_pay_at":settle["as_of"],
    }


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--name",required=True)
    name = parser.parse_args().name
    assert re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_-]+",name)
    out = HERE/name
    out.mkdir(mode=0o700,exist_ok=False)
    canonical = PORTAL/"domains/historical_performance"
    protected = [canonical/"asset_research.py",canonical/"asset_research_routes.py"]
    load_candidate()
    from domains.user_config import managed_close as native_close
    from domains.historical_performance import managed_close
    assert native_close.registry()["runs"]=={} and managed_close.catalog()["current_sources"]=={}
    protected += [native_close.REGISTRY,managed_close.CATALOG]
    source = read(HERE/"ETF_CLOSE_REVIEW.json")
    protected += [PROJECT/source[k]["path"] for k in ("sqlite","packet","funds","calendar")]
    before = {str(path.relative_to(PROJECT)):sha(path) for path in protected}
    independent = audit_local_source()
    state = out/"state"
    state.mkdir(mode=0o700)
    commands = []
    historical = "2021-07-30T20:00:00Z"
    exitcode, missing = cli(state,"read",at=historical)
    assert (exitcode,missing)==(2,{"status":"rejected","reason":"ASSET_RESEARCH_PREVIEW_UNKNOWN"})
    commands.append(["prepublication_cli_read",exitcode,missing["reason"]])

    started = datetime.now(timezone.utc)
    with ThreadPoolExecutor(max_workers=2) as workers:
        first, second = list(workers.map(lambda _:cli(state,"publish-preview"),range(2)))
    ended = datetime.now(timezone.utc)
    assert first==second and first[0]==0, (first[0],first[1].get("reason"),second[0],second[1].get("reason"))
    commands += [["publish_preview_concurrent_first",first[0]],["publish_preview_concurrent_second",second[0]]]
    record = first[1]
    seen = record["available_at"]
    assert started<=datetime.fromisoformat(record["registered_at"])<=datetime.fromisoformat(seen)<=ended
    before_first = (datetime.fromisoformat(seen)-timedelta(microseconds=1)).isoformat().replace("+00:00","Z")
    report = record["data"]["report"]
    evidence = record["data"]["evidence"]
    cps = record["data"]["checkpoints"]
    assert report["first_input_complete_at"]<record["registered_at"]
    assert datetime.fromisoformat(evidence["source_archive_received_at"])==datetime.fromisoformat(independent["archive_received_at"])
    assert evidence["historical_project_intake_at"] is evidence["current_formal_etf_run_id"] is None
    assert report["execution_assumptions"]["actual_broker_cash_at"] is None
    assert report["execution_assumptions"]["formal_admission"] is False
    assert [report["opening_nav"],report["closing_nav"]]==independent["hand_calculated_nav_usd"]==["104660.69","104160.37"]
    assert report["fees"]=="0.00" and report["cost_policy"]=="10_bps_one_way_rounded_per_fill_in_USD"
    assert report["net_return_pct"]=="-0.47804062"
    assert [point["event_upper_seq"] for point in report["valuations"]]==[7,8]
    assert [point["at"] for point in report["valuations"]]==source["window"]
    assert cps[0]["native_kind"]=="rebalance" and cps[0]["source_event_time"]<cps[0]["valuation_cut"]
    assert cps[1]["native_kind"]=="settle" and cps[1]["source_event_time"]==cps[1]["valuation_cut"]
    assert cps[0]["cumulative_fees"]==cps[1]["cumulative_fees"]==independent["pre_liquidation_fee_to_date_usd"]
    assert evidence["same_cutoff_liquidation_not_used"]["fees_to_date"]==independent["post_liquidation_fee_to_date_usd"]
    assert evidence["same_cutoff_liquidation_not_used"]["event_upper_seq"]==9
    assert evidence["market_calendar"]["listing_mic"]=="ARCX"
    assert evidence["market_calendar"]["exception_notice_sha256"]==independent["arca_archive_sha256"]
    text = json.dumps(record,ensure_ascii=False)
    assert all(f'"{field}"' not in text for field in ("price","close","closeadj","closeunadj","quote_rows","vendor_rows"))
    (out/"report_summary.json").write_text(json.dumps(record,ensure_ascii=False,indent=2)+"\n")

    for label, cut, expected in (("historical_close",historical,"not_yet_available"),
                                  ("one_microsecond_before",before_first,"not_yet_available"),
                                  ("first_available",seen,"available")):
        code, result = cli(state,"read",at=cut)
        assert code==0 and result["status"]==expected
        if expected=="available":
            assert result["data"]==record["data"]
        else:
            assert set(result)=={"status","decision_at"}
        commands.append([label,code,expected])

    http = []
    with portal(state) as base:
        for label, cut, status in (("historical_close",historical,"not_yet_available"),
                                   ("one_microsecond_before",before_first,"not_yet_available"),
                                   ("first_available",seen,"available")):
            code, result = request(base,API,at=cut)
            assert code==200 and result["status"]==status
            if status=="available":
                assert result["data"]==record["data"]
            else:
                assert set(result)=={"status","decision_at"}
            http.append([label,code,status])
        code, html = request(base,PAGE,at=seen)
        assert code==200 and all(word in html for word in (
            "沿用账本持仓的前日估值","收盘结算截面","2021 年当时的项目行情收件与实际券商付款仍缺凭证","SPY ETF"))
        (out/"html_receipt.json").write_text(json.dumps({
            "http_status":code,"matched_labels":["沿用账本持仓的前日估值","收盘结算截面","研究时点与真实收件缺口"],
            "as_of":seen},ensure_ascii=False,indent=2)+"\n")
    with portal(state) as reopened:
        code, result = request(reopened,API,at=seen)
        assert code==200 and result["data"]==record["data"] and result["available_at"]==seen
        http.append(["reopened_new_server",code,result["status"]])

    for mode, reason in (("adjusted","ETF_CLOSE_PRICE_BASIS_OR_MARK_MISMATCH"),
                         ("missing_position","ETF_CLOSE_NATIVE_HOLDING_MISSING")):
        bad_state = out/mode
        bad_state.mkdir(mode=0o700)
        code, result = cli(bad_state,"publish-preview",injection=mode)
        assert (code,result)==(2,{"status":"rejected","reason":reason}),result
        commands.append([mode,code,reason])
        with portal(bad_state) as base:
            code, result = request(base,API,at=seen)
            assert (code,result)==(404,{"error":"ASSET_RESEARCH_PREVIEW_UNKNOWN"})
            http.append([mode+"_no_publication",code,result["error"]])

    legacy_state = out/"legacy_preview"
    legacy_state.mkdir(mode=0o700)
    code, legacy = cli(legacy_state,"publish-preview",case="spy-etf")
    assert code==0 and legacy["data"]["case"]=="spy-etf" and legacy["data"]["report"]["report_id"]!=report["report_id"],legacy.get("reason")
    commands.append(["original_spy_research_case",code])
    after = {str(path.relative_to(PROJECT)):sha(path) for path in protected}
    assert before==after
    verification = {
        "exit_code":0,"independent_local_source":independent,"cli":commands,"http":http,
        "actual_clock":{"inputs_ready_at":report["first_input_complete_at"],"registered_at":record["registered_at"],
                        "available_at":seen,"before_available_at":before_first,"historical_project_intake_at":None},
        "report_id":report["report_id"],"verified_unchanged_sha256":before,
        "current_formal_etf_run_id":None,"uses_vendor_raw_prices_in_deliverables":False,
        "canonical_current_03_approved_run_count":0,"canonical_current_04_source_count":0,
    }
    (out/"verification.json").write_text(json.dumps(verification,ensure_ascii=False,indent=2)+"\n")
    print(f"Verified {len(commands)} native CLI outcomes and {len(http)} native HTTP outcomes, plus ETF HTML and raw-to-normalized checks.")


if __name__=="__main__":
    main()
