"""October 2026 archive census and bounded native dual-factor replay."""
from argparse import ArgumentParser
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import csv
import io
import json
import shutil
import sqlite3
import subprocess
import sys
from zipfile import ZipFile

import pandas as pd
import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
SEL = HERE.parent
PARALLEL = SEL.parent
AREA = ROOT / "因子研究与量化选股"
RESEARCH = AREA / "研究数据"
ARCHIVE = RESEARCH / "Sharadar全历史_2026-12-01"
DERIVED = RESEARCH / "Sharadar研究适用性审查_2026-12-01"
SEC = RESEARCH / "云端归档_2026-11-30"
FRAMEWORK = AREA / "研究框架"
D = AREA / "研究推进_2026-12-01/D_首批指标计算"
PORTAL = ROOT / "05_数据与运行支撑/Investment_OS_2.0"
REGISTRY = PORTAL / "local/data_support/quote_batches.sqlite3"
W27 = SEL / "wave27"
W26 = SEL / "wave26"
PERIOD = "202610"
OCTOBER_END = "2026-10-30"
SCOPE = "bounded_real_stock_subset_research_only"
CASES = {
    "AAPL": (199059, "0000320193", "037833100", 3571),
    "MSFT": (198508, "0000789019", "594918104", 7372),
    "WMT": (199233, "0000104169", "931142103", 5331),
    "C": (198215, "0000831001", "172967424", 6021),
}
IDS = {case[0] for case in CASES.values()}
ACTIVE_TEST = {"AAPL", "MSFT", "WMT"}
VERSIONS = {
    "Mom12m": "Sharadar_Mom12m_closeadj_complete11_v1",
    "AssetGrowth": "Sharadar_AssetGrowth_ARY_consecutiveFY_scoped_v1",
}


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write(path, data):
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False, allow_nan=False) + "\n", encoding="utf-8")


def stamp(value):
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def instant(value):
    timestamp = datetime.fromisoformat(value)
    check(timestamp.utcoffset() == timedelta(0), "UTC_CLOCK_REQUIRED")
    return timestamp


def native():
    spec = spec_from_file_location("wave28_original_selection", SEL / "selection.py")
    mod = module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def existing_sources():
    selection = native()
    _, refs, sessions, index, schedule = selection.load_source()
    check(all((f, PERIOD) not in index and (f, PERIOD) not in schedule for f in VERSIONS), "EXISTING_NATIVE_202610_BATCH_FOUND")
    sys.path.insert(0, str(FRAMEWORK))
    import sharadar_batch
    import sharadar_assets
    from sharadar_adapter import available_after
    iface, ruling = sharadar_batch.read_bound_source()
    declared = load(D / "input_interface.json")
    for info in declared["code_bindings"]:
        path = Path(info["path"])
        check(sha(path) == info["recorded"], "ORIGINAL_FACTOR_KERNEL_DRIFT")
    calendar = pd.DataFrame(sessions, columns=["session_date", "open_at", "close_at"])
    indices = {pd.Period(day, freq="M"): day for day, _, _ in sessions}
    month = pd.Period(PERIOD, freq="M")
    days = [indices[t] for t in pd.period_range(month - 12, month - 1, freq="M")]
    close = next(end for day, _, end in sessions if day == OCTOBER_END)
    check(indices[month] == OCTOBER_END and days[0] == "2025-10-31" and days[-1] == "2026-09-30",
          "XNAS_EXACT_MOMENTUM_DATES_CHANGED")
    paths = {k: Path(v) for k, v in iface["datasets"].items()}
    pins = {SEL/"selection.py", SEL/"policy.json", selection.CONTRACT, selection.EXPORT/"manifest.json",
            D/"input_interface.json", D/"factor_specs.json", Path(refs["calendar"]["path"]),
            *[Path(ruling[k]) for k in ("path","interface_path","ruling_path")],
            *[Path(info["path"]) for info in declared["code_bindings"]],
            *[paths[n] for n in ("eligibility","quotes","annual_assets","actions","rights_use_exceptions",
                                  "financial_reliability_notices","KHC_asset_version_overlay")]}
    return selection, sharadar_batch, sharadar_assets, available_after, paths, pins, calendar, close, days


def primary_archive(inventory):
    """Read only these four known small members from each already-approved SEC archive."""
    root = SEC / "staging_raw"
    files = [root / n for n in ("submissions.zip", "companyfacts.zip")]
    primary = {}
    for path in files:
        record, = [x for x in inventory if isinstance(x, dict) and x.get("title") == path.name]
        check(path.stat().st_size == int(record["size"]) and record["shared"] is False, "SEC_ARCHIVE_METADATA_DRIFT")
    with ZipFile(files[0]) as filings, ZipFile(files[1]) as facts:
        for symbol, (_, cik, _, _) in CASES.items():
            ss = filings.read(f"CIK{cik}.json")
            ff = facts.read(f"CIK{cik}.json")
            submissions, accounting = json.loads(ss), json.loads(ff)
            check(int(submissions["cik"]) == int(accounting["cik"]) == int(cik), "SEC_MEMBER_CIK_MISMATCH")
            recent = submissions["filings"]["recent"]
            kfilings = {}
            for i, form in enumerate(recent["form"]):
                if form != "10-K" or not ("2024-01-01" <= recent["filingDate"][i] <= "2026-11-30"):
                    continue
                rpt = recent["reportDate"][i]
                check(rpt not in kfilings, "DUPLICATE_ANNUAL_REPORT_ACCEPTANCE")
                kfilings[rpt] = {key: recent[key][i] for key in
                                 ("filingDate","acceptanceDateTime","reportDate","accessionNumber","primaryDocument")}
            values = accounting["facts"]["us-gaap"]["Assets"]["units"]["USD"]
            primary[symbol] = {
                "metadata": {k: submissions[k] for k in ("cik","tickers","exchanges","sic","name")},
                "recent_10K": kfilings, "assets_native_USD_rows": values,
                "sha256": {"submissions": sha256(ss).hexdigest(), "companyfacts": sha256(ff).hexdigest()},
            }
    return primary


def local_archive():
    manifest = ARCHIVE / "download_manifest.json"
    paths = {manifest, ARCHIVE/"DATA_HANDOFF.md", SEC/"cloud_archive_index_v3.json"}
    by_table = {}
    raw_files = {}
    for name in ("stocks","fundamentals","tickers","actions"):
        audit_path = ARCHIVE/f"clean/{name}.audit.json"
        receipt_path = ARCHIVE/f"evidence/{name}.json"
        data = ARCHIVE/f"clean/{name}.parquet"
        ri, = [i for i in load(manifest)["tables"] if i["table"] == name]
        a = load(audit_path)
        check(ri == load(receipt_path) and ri["status"] == "DOWNLOADED"
              and a["source_sha256"] == ri["sha256"] and data.stat().st_size == a["parquet_bytes"],
              "LICENSED_ARCHIVE_RECEIPT_OR_PARQUET_FOOTER_SIZE_MISMATCH")
        paths.update((audit_path, receipt_path))
        by_table[name] = {"received_finished_at": ri["completed_at"], "raw_archive_sha256_previously_sealed": ri["sha256"],
                         "parquet_sha256_previously_sealed": a["parquet_sha256"], "path": str(data),
                         "read_scope": "fixed archived source; bounded predicates; full source digest previously sealed"}
        raw_files[name] = data
    index = load(SEC/"cloud_archive_index_v3.json")
    entries = index["files_excluding_this_index"]
    secure_receipts = {}
    for name in ("submissions.zip", "companyfacts.zip"):
        i, = [x for x in entries if x.get("title") == name]
        secure_receipts[name] = {"documented_archive_possession_upper_bound": i["created_time"],
                                 "actual_local_ingestion_original_exact_at": None}
    primary = primary_archive(entries)
    return by_table, raw_files, secure_receipts, primary, paths


def current_registry(pins):
    canonical = PARALLEL/"research/wave29/moderator_canonical_intake/CANONICAL_05_PERSISTED.json"
    source = PORTAL/"domains/data_support/close_batches.py"
    pins.update((REGISTRY, canonical, source, source.with_name("close_batch_authority.json")))
    desc = load(canonical)
    state = HERE/"isolated_archive_check"
    state.mkdir(exist_ok=True, mode=0o700)
    p = state/REGISTRY.name
    shutil.copyfile(REGISTRY,p)
    p.chmod(0o600)
    before = sha(REGISTRY)
    check(before == desc["sqlite_sha256"], "SOURCE_REGISTRY_CHANGED")
    with closing(sqlite3.connect(REGISTRY.as_uri()+"?mode=ro&immutable=1",uri=True)) as c:
        stored = c.execute("select id, body from portal_records where kind=?",("05_close_batch",)).fetchall()
    ids_days = sorted({(x["security_id"],x["session_date"]) for _, body in stored for x in json.loads(body)["proof"]["rows"]})
    cmd = [sys.executable,"-B","-m","domains.data_support.close_batches","read-session","--state",str(state),
           "--as-of",desc["durable_registered_at"],"--session",OCTOBER_END]
    proc = subprocess.run(cmd,cwd=PORTAL,capture_output=True,text=True,timeout=30)
    outcome = json.loads(proc.stdout)
    check(proc.returncode == 2 and outcome["reason"] == "CLOSE_BATCH_NOT_VISIBLE"
          and sha(REGISTRY) == sha(p) == before, "NATIVE_05_ARCHIVE_READBACK_DIFFERS")
    return {"registered_batches":len(stored),"registered_rows":[list(item) for item in ids_days],"command":cmd,"cwd":str(PORTAL),
            "exit":proc.returncode,"outcome":outcome}


def get_eligibility(paths, primary, pins, price_at_close):
    prefix = DERIVED/"derived"
    dataset = {
        "identity": prefix/"security_master_native.csv", "venue":prefix/"exchange_intervals_vendor_reconstruction.csv",
        "life":prefix/"listing_life_boundaries.csv", "sic":prefix/"sic_intervals_vendor_reconstruction.csv",
        "paired":prefix/"paired_historical_events.csv",
    }
    pins.update(dataset.values())
    by_role = {}
    for role,path in dataset.items():
        with path.open(encoding="utf-8",newline="") as f:
            by_role[role] = [row for row in csv.DictReader(f) if row.get("ticker") in CASES]
    rule_path = DERIVED/"review_batch_v2/build_membership_v2.py"
    pins.add(rule_path)
    next_scope = pq.read_table(paths["eligibility"],columns=["permaticker"],filters=[("score_month","==",int(PERIOD))])
    check(len(next_scope) == 0, "202610_ELIGIBILITY_ALREADY_EXISTS")
    bound_list = W26/"public/wmt_listing.html"
    public = W26/"public_capture.json"
    pins.update((bound_list,public))
    wmt = load(public)["wmt_listing"]
    check(sha(bound_list) == wmt["response_sha256"] and "931142103" in bound_list.read_text(encoding="utf-8")
          and "December 9th, 2025" in bound_list.read_text(encoding="utf-8"), "WMT_OFFICIAL_VENUE_SOURCE_CHANGED")
    sample = []
    for symbol,(number,cik,cusip,sic_id) in CASES.items():
        identity, = [r for r in by_role["identity"] if r["ticker"]==symbol]
        venue, = [r for r in by_role["venue"] if r["ticker"]==symbol and r["start_date"]<=OCTOBER_END
                  and (not r["end_date_inclusive"] or OCTOBER_END <=r["end_date_inclusive"])]
        sic, = [r for r in by_role["sic"] if r["ticker"]==symbol and r["start_date"]<=OCTOBER_END
                and (not r["end_date_exclusive"] or OCTOBER_END < r["end_date_exclusive"])]
        life, = [r for r in by_role["life"] if r["ticker"]==symbol]
        event = [r for r in by_role["paired"] if r["ticker"]==symbol and r["event_family"]=="exchange"]
        original = primary[symbol]["metadata"]
        check(int(identity["permaticker"]) == int(life["permaticker"]) == int(sic["permaticker"]) == number
              and identity["current_company_cik_candidate"]==cik and cusip in identity["cusips"].split()
              and "Common Stock" in identity["category"] and int(float(sic["sic_code"]))==int(original["sic"])==sic_id
              and sic_id != 6798 and symbol in original["tickers"] and not life["common_unit_separation_dates"]
              and not life["last_trade_exit_dates"] and life["first_price_date"]<=OCTOBER_END<=life["last_price_date"]
              and symbol in price_at_close, "REPRESENTATIVE_NATIVE_ID_OR_PIT_EVIDENCE_CONFLICT")
        expected_venue = "NASDAQ" if symbol in ACTIVE_TEST else "NYSE"
        check(venue["exchange"] == expected_venue, "OCTOBER_REPRESENTATIVE_LISTING_MISMATCH")
        if symbol == "WMT":
            check(any(e["date"]=="2025-12-09" and e["from_value"]=="NYSE" and e["to_value"]=="NASDAQ"
                      and e["pair_valid"]=="True" for e in event), "WMT_VENDOR_ACTION_PAIR_MISSING")
        reason = "ELIGIBLE_VENDOR_RECONSTRUCTION" if symbol in ACTIVE_TEST else "NOT_NASDAQ_AT_MONTH_END"
        sample.append({
            "score_month": int(PERIOD), "security_id": identity["security_id"], "permaticker": number,
            "ticker": symbol, "eligible": symbol in ACTIVE_TEST, "eligibility_reason":reason,
            "issuer_cik":cik, "common_cusip":cusip, "vendor_sic":sic_id, "venue_at_october_end":venue["exchange"],
            "vendor_venue_basis":venue["left_boundary_basis"], "vendor_venue_effective_from":venue["start_date"],
            "last_trade_exit":None,"last_trade_exit_evidence":"none in bound vendor source for these four securities",
            "sec_snapshot_sic":int(original["sic"]), "eligibility_unknown":False,
            "venue_has_paired_history_events":bool(event),
            "venue_evidence_basis":"PAIRED_EXCHANGE_EVENTS_PLUS_LIFE" if event else
                                      "LAST_LISTED_METADATA_PLUS_NO_OMITTED_EVENTS_ASSUMPTION",
            "scope":"bounded vendor reconstruction for selected four IDs; no 202610 roster admission",
        })
    return sample, len(next_scope)


def full_date_price(paths, raw_stock, dates):
    cols = ["ticker","date","close","closeadj","closeunadj","volume"]
    source = pq.read_table(raw_stock,columns=cols, filters=[("date","==",OCTOBER_END)]).to_pylist()
    bound = pq.read_table(paths["quotes"],columns=cols+["permaticker","canonical_ticker"],filters=[
        ("date","==",date.fromisoformat(OCTOBER_END))]).to_pylist()
    ids = {row["permaticker"] for row in bound}
    raw_by_ticker = {x["ticker"]: x for x in source}
    bound_by_ticker = {x["ticker"]: x for x in bound}
    check(len(raw_by_ticker) == len(source) and len(bound_by_ticker) == len(ids) == len(bound),
          "DUPLICATED_OCTOBER_PROVIDER_OR_INDEXED_KEYS")
    matched = set(raw_by_ticker) & set(bound_by_ticker)
    changed = 0
    for symbol in matched:
        a,b = raw_by_ticker[symbol],bound_by_ticker[symbol]
        for field in cols[2:]:
            if not a[field]:
                check(b[field] is None, "RAW_NULL_NORMALIZATION_MISMATCH")
                continue
            if b[field] is None or Decimal(str(a[field])) != Decimal(str(b[field])):
                changed += 1
    all_prices = pq.read_table(paths["quotes"],columns=["permaticker","ticker","date","closeadj"],filters=[
        ("date","in",list(map(date.fromisoformat,dates))),("permaticker","in",sorted(IDS))]).to_pandas()
    raw_subset = pq.read_table(raw_stock,columns=["ticker","date","closeadj"],filters=[
        ("date","in",dates),("ticker","in",list(CASES))]).to_pylist()
    raw_sub = {(r["ticker"],r["date"]):Decimal(r["closeadj"]) for r in raw_subset}
    check(len(raw_sub) == len(raw_subset) == len(all_prices) == len(dates)*len(CASES)
          and all(raw_sub[(r.ticker,str(r.date))] == Decimal(str(r.closeadj)) for r in all_prices.itertuples()),
          "MOMENTUM_SAMPLE_RAW_TO_BOUND_ID_PRICE_MISMATCH")
    check(set(CASES) <= set(bound_by_ticker), "MISSING_OCT_30_SAMPLE_PRICES")
    same_date_basis = {
        "raw_EOD_date_rows": len(source), "stable_native_id_bound_date_rows": len(bound),
        "ticker_join_keys":len(matched), "raw_only_ticker_rows":len(raw_by_ticker.keys()-bound_by_ticker.keys()),
        "bound_only_ticker_rows":len(bound_by_ticker.keys()-raw_by_ticker.keys()),"differing_matched_float_or_null_fields":changed,
        "current_eligible_pool_membership_denominator":None,
        "scope":"All 10-30 rows in licensed archived file and bound projection. Completeness versus eligible cohort unknown.",
    }
    return same_date_basis, all_prices, raw_sub, {s:bound_by_ticker[s]["permaticker"] for s in CASES}


def filing_assets(paths, raw, primary, source_close, calculate_available):
    fields = ["ticker","dimension","date","reportperiod","fiscalperiod","assets","lastupdated"]
    selected = pq.read_table(raw,columns=fields,filters=[
        ("ticker","in",list(ACTIVE_TEST)),("dimension","==","ARY"),("date",">=","2024-01-01"),
        ("date","<","2026-12-01")]).to_pylist()
    previous = pq.read_table(paths["annual_assets"], columns=["permaticker","fiscalperiod","date","assets"], filters=[
        ("permaticker","in",sorted(IDS)),("date",">=",date(2024,1,1))]).to_pylist()
    old_keys = {(r["permaticker"],r["fiscalperiod"],str(r["date"])) for r in previous}
    seen, rows, verify = set(), [], {}
    for a in sorted(selected, key=lambda x:(x["ticker"],x["date"])):
        symbol = a["ticker"]
        number = CASES[symbol][0]
        key = number, a["fiscalperiod"], a["date"]
        check(key not in seen and a["fiscalperiod"].endswith("-FY"), "AMBIGUOUS_RAW_ARY_VINTAGE")
        seen.add(key)
        sec = primary[symbol]
        initial = sec["recent_10K"][a["reportperiod"]]
        cod = initial["accessionNumber"]
        reports = [v for v in sec["assets_native_USD_rows"] if v["accn"]==cod and v["form"]=="10-K"
                   and v["end"]==a["reportperiod"] and v["filed"]==initial["filingDate"]]
        check(len(reports)==1 and Decimal(a["assets"])==reports[0]["val"] and
              initial["filingDate"]==a["date"] and int(a["fiscalperiod"][:4])==reports[0]["fy"],
              "ORIGINAL_10K_ARY_AGREEMENT_FAILED")
        model_at = calculate_available(a["date"])
        accepted = instant(initial["acceptanceDateTime"])
        check(accepted <= model_at, "SEC_ORIGINAL_ACCEPTANCE_AFTER_CONSERVATIVE_MODEL_BOUND")
        rows.append({
            "permaticker":number,"date":a["date"],"reportperiod":a["reportperiod"],"fiscalperiod":a["fiscalperiod"],
            "available_after_close_utc":stamp(model_at), "assets":a["assets"],"currency_metadata_at_snapshot":"USD",
        })
        verify.setdefault(symbol, []).append({
            "fiscalperiod":a["fiscalperiod"],"reportperiod":a["reportperiod"],"asset_value_usd":a["assets"],
            "snapshot_original_dimension":"ARY","filing_date":a["date"],"vendor_last_updated_date":a["lastupdated"],
            "sec_original_10k_accession":cod, "sec_accepted_utc":stamp(accepted),
            "sec_first_universal_publication_utc":None, "model_available_at":stamp(model_at),
            "eligible_to_enter_october_feature_inputs":model_at<=source_close,
            "present_in_prior_bound_ARY_derived_index":key in old_keys,
        })
    check(sum(r["eligible_to_enter_october_feature_inputs"] and not r["present_in_prior_bound_ARY_derived_index"]
              for facts in verify.values() for r in facts)==2
          and not verify["AAPL"][-1]["eligible_to_enter_october_feature_inputs"], "SPECIFIC_NEW_OR_LATE_ARY_CHECK_CHANGED")
    return pd.DataFrame(rows), verify


def comparable_controls(pins):
    source = W27/"prospective.py"
    pins.add(source)
    run = [sys.executable,"-B",str(source),"--admission-id","202610-no-full-cohort",
           "--as-of","2026-12-07T21:00:00Z"]
    proc = subprocess.run(run,cwd=ROOT,capture_output=True,text=True,timeout=25)
    result = json.loads(proc.stdout)
    check(proc.returncode==2 and result["reason"]=="PROSPECTIVE_ADMISSION_NOT_REGISTERED",
          "FULL_COHORT_INTAKE_NOT_REJECTED")
    return {"command":run,"exit_code":proc.returncode,"response":result,"cwd":str(ROOT)}


def calculate():
    native_02,kernel,assets_kernel,available_after,paths,pins,calendar,close,dates=existing_sources()
    raw_receipts,raw,sec_receipts,primary,extra=local_archive()
    pins.update(extra)
    date_index,prices,raw_sub,at_close=full_date_price(paths,raw["stocks"],dates)
    memberships,current_count=get_eligibility(paths,primary,pins,at_close)
    for member in memberships:
        check(member["permaticker"]==at_close[member["ticker"]], "MARK_SECURITY_ID_MISMATCH")
    exceptions=load(paths["rights_use_exceptions"])
    actions = pq.read_table(paths["actions"],columns=["permaticker","date","action","economic_role"],filters=[
        ("permaticker","in",sorted(IDS)),("date",">=",dates[0]),("date","<=",OCTOBER_END)]).to_pylist()
    check(all(a["action"] in {"dividend","exchangefrom","exchangeto"} for a in actions), "UNREVIEWED_SAMPLE_ACTION")
    membership=pd.DataFrame(memberships)
    schedule=pd.DataFrame([{"score_month":int(PERIOD),"last_month_session_close_utc":stamp(close)}])
    cutoff=close+timedelta(seconds=1)
    raw_mom = kernel.build_momentum(membership,prices,schedule,calendar,exceptions)
    def available(d):
        return available_after(pd.Series([d]),calendar).iloc[0].to_pydatetime()
    annual, filings = filing_assets(paths,raw["fundamentals"],primary,cutoff,available)
    notices = pd.read_csv(paths["financial_reliability_notices"],keep_default_na=False)
    overlay = load(paths["KHC_asset_version_overlay"])
    raw_assets = assets_kernel.build_asset_batch_vectorized(membership,annual,calendar,{int(PERIOD):cutoff},notices,overlay)
    detail = []
    for factor,frame,direction in (("Mom12m",raw_mom,1),("AssetGrowth",raw_assets,-1)):
        ranks = kernel.native_score(frame.loc[frame.eligible],factor,direction)
        pct = dict(zip(ranks.security_id,ranks.score,strict=True))
        for row in frame.itertuples():
            info = next(r for r in memberships if r["security_id"]==row.security_id)
            if not row.eligible:
                check(pd.isna(row.raw_value) and row.factor_input_reason=="NOT_NASDAQ_AT_MONTH_END", "NYSE_CONTROL_GOT_A_SCORE")
                detail.append({"factor":factor,"security_id":row.security_id,"ticker":info["ticker"],
                               "eligible_in_subset":False,"reason":row.factor_input_reason,"raw_value":None,
                               "subset_percentile":None})
                continue
            sym = info["ticker"]
            if factor=="Mom12m":
                expected = raw_sub[(sym,dates[-1])] / raw_sub[(sym,dates[0])] - 1
                selected = {"first":dates[0],"last":dates[-1],"source_month_end_quotes":len(dates)}
            else:
                visible = [r for r in filings[sym] if r["eligible_to_enter_october_feature_inputs"]]
                prior,current = visible[-2:]
                expected=Decimal(current["asset_value_usd"])/Decimal(prior["asset_value_usd"])-1
                check((row.reportperiod_prior,row.reportperiod)==(prior["reportperiod"],current["reportperiod"]),
                      "NATIVE_ARY_SELECTED_DIFFERENT_PAIR")
                selected = {"prior":prior["reportperiod"],"current":current["reportperiod"]}
            check(abs(Decimal(str(row.raw_value))-expected) < Decimal("0.000000000000001"),
                  "NATIVE_AND_INDEPENDENT_RATIO_DIFFER")
            detail.append({"factor":factor,"security_id":row.security_id,"ticker":sym,
                           "eligible_in_subset":True,"reason":None,"native_raw_value":row.raw_value,
                           "independent_raw_ratio":str(expected),"subset_percentile":pct[row.security_id],
                           "selected_inputs":selected})
    check(len(detail)==8 and sum(r["eligible_in_subset"] for r in detail)==6, "SUBSET_COVERAGE_CHANGED")
    native_05=current_registry(pins)
    reject=comparable_controls(pins)
    source_clocks=[instant(v["received_finished_at"]) for v in raw_receipts.values()]
    source_clocks.extend(instant(v["documented_archive_possession_upper_bound"]) for v in sec_receipts.values())
    source_clocks.append(instant(load(W26/"public_capture.json")["wmt_listing"]["received_at"]))
    evidence={
        "scope": SCOPE, "source_period":PERIOD,"real_full_pool_count":None,"real_full_pool_scores_generated":0,
        "full_pool_qualifications_in_bound_archive":current_count,
        "observed_cohort_close_at":stamp(close),"original_t_plus_1second_reference":stamp(cutoff),
        "latest_prior_source_possession_bound_at":stamp(max(source_clocks)),
        "clock_semantics":"Model cutoff filters feature dates only. It is never a project publication or receipt timestamp.",
        "source_stock_receipts":raw_receipts,"compact_SEC_members":{
            sym:{"sha256":obj["sha256"],"identity":obj["metadata"]} for sym,obj in primary.items()},
        "SEC_zip_possession":sec_receipts,"october_30_price_census":date_index,"momentum_dates":dates,
        "individual_candidate_eligibility":memberships,"representative_actions":actions,"annual_filings":filings,
        "bounded_real_values":detail,"05_registered_session_readback":native_05,"prospective_full_cohort_refusal":reject,
        "bounded_issuer_currency_scope":"USD fact amounts independently checkable in each source 10-K; no across-class AG bridging.",
        "source_pins":[{"path":str(p),"sha256":sha(p)} for p in sorted(pins)],
    }
    return evidence


def produce():
    evidence = calculate()
    path, receipt_path = HERE/"coverage_and_sample.json", HERE/"producer_receipt.json"
    if receipt_path.exists():
        previous = load(receipt_path)
        check(load(path) == evidence and sha(path)==previous["evidence_sha256"], "CALCULATED_RESULT_NOT_REPRODUCIBLE")
        return previous
    write(path,evidence)
    now = datetime.now(timezone.utc)
    check(now >= instant(evidence["latest_prior_source_possession_bound_at"]), "SOLE_PROJECT_SOURCE_POSSESSION_IS_LATER")
    record={"status":"ISOLATED_REAL_SUBSET_PRODUCED","source_period":PERIOD,"scope":SCOPE,
            "native_full_pool_count":None,"candidate_eligibility_count":3,"native_factor_values_produced":6,
            "evidence_sha256":sha(path),"sample_scores_first_materialized_at":stamp(now),
            "source_information_cutoff_at":evidence["original_t_plus_1second_reference"],
            "actual_historical_publication_or_intake_at":None}
    write(receipt_path,record)
    return record


def receive(as_of):
    evidence_path=HERE/"coverage_and_sample.json"
    origin=load(HERE/"producer_receipt.json")
    evidence=load(evidence_path)
    check(origin["scope"]==evidence["scope"]==SCOPE
          and origin["source_period"]==PERIOD and sha(evidence_path)==origin["evidence_sha256"],
          "RESEARCH_SUBSET_RECEIPT_PROFILE_MISMATCH")
    first=instant(origin["sample_scores_first_materialized_at"])
    boundary=instant(evidence["latest_prior_source_possession_bound_at"])
    now=datetime.now(timezone.utc)
    requested=instant(as_of) if as_of else now
    check(requested<=now,"REQUESTED_AS_OF_IN_FUTURE")
    check(requested>=boundary and requested>=first and first>=boundary, "SUBSET_NOT_VISIBLE_BEFORE_ACTUAL_PRODUCTION")
    prior_path=HERE/"subset_02_receipt.json"
    if prior_path.exists():
        record=load(prior_path)
        check(record["producer_sha256"]==sha(HERE/"producer_receipt.json"),"SUBSET_RECEIPT_PRODUCER_CHANGED")
        check(instant(record["02_first_received_at"])<=requested, "SUBSET_RECEIPT_NOT_VISIBLE")
        for binding in record["factor_batches"].values():
            check(sha(HERE/binding["csv_path"])==binding["csv_sha256"],"SCOPE_SEALED_SCORE_BYTES_CHANGED")
        return record
    check(as_of is None,"READ_ONLY_QUERY_CANNOT_CREATE_SUBSET_RECEIPT")
    src=native()
    ids={row["security_id"] for row in evidence["individual_candidate_eligibility"] if row["eligible"]}
    batches={}
    for factor,version in VERSIONS.items():
        rows=[r for r in evidence["bounded_real_values"] if r["factor"]==factor and r["eligible_in_subset"]]
        metadata = {
            "factor_id":factor,"period_id":PERIOD,"definition_version":version,
            "batch_id":f"research-subset:oct2026:{factor}", "rows":len(rows),
            "batch_status":"COMPLETE_NONEMPTY","complete_batch":True,"eligible_denominator":len(ids),
            "eligible_without_valid_score":len(ids)-len(rows),
            "signal_available_at":origin["sample_scores_first_materialized_at"],
        }
        root=io.StringIO(newline="")
        writer=csv.DictWriter(root,fieldnames=src.SCORE_COLUMNS)
        writer.writeheader()
        for r in rows:
            writer.writerow({"period_id":PERIOD,"security_id":r["security_id"],"factor_id":factor,
                             "definition_version":version,"signal_available_at":metadata["signal_available_at"],
                             "score":str(r["subset_percentile"])})
        data=root.getvalue().encode()
        entry={**{k:metadata[k] for k in ("factor_id","period_id","definition_version","batch_id","rows")},
               "status":metadata["batch_status"]}
        received=src.receive_scores(entry,metadata,data,ids,datetime.now(timezone.utc))
        check(received.keys()==ids and len(received)==3, "ORIGINAL_RESEARCH_SUBSET_SCORE_SET_MISMATCH")
        csv_path=HERE/f"{factor}_subset_only.csv"
        csv_path.write_bytes(data)
        batches[factor]={"csv_path":csv_path.name,"csv_sha256":sha(csv_path),
                         "observe_clock_only":evidence["original_t_plus_1second_reference"],
                         "source_native_02_metadata":metadata,"original_native_rows":len(received)}
    record={"status":"ORIGINAL_02_RESEARCH_SUBSET_VALUES_READ","purpose":SCOPE,"period":PERIOD,
            "producer_sha256":sha(HERE/"producer_receipt.json"),"02_first_received_at":stamp(datetime.now(timezone.utc)),
            "factor_batches":batches,"full_mother_denominator":None,"full_pool_partial_result_reused_as_target":False,
            "analysis_target":None,"order_authorization":False}
    write(prior_path,record)
    return record


def readback():
    result=calculate()
    path=HERE/"coverage_and_sample.json"
    check(load(path)==result and sha(path)==load(HERE/"producer_receipt.json")["evidence_sha256"],
          "DATA_OR_ARITHMETIC_CHANGED_ON_RERUN")
    receipt=receive(None)
    check(receipt==load(HERE/"subset_02_receipt.json") and receipt["analysis_target"] is None,"RECEIPT_READBACK_DIFFERS")
    return {"status":"PASS_EXACT_SOURCE_REPLAY_AND_RECEIPT", "full_mother_denominator":None, "actual_full_batch":0}


def main():
    cli=ArgumentParser(description=__doc__)
    cli.add_argument("mode",choices=["produce","receive","verify"])
    cli.add_argument("--as-of")
    args=cli.parse_args()
    try:
        if args.mode=="receive":
            value=receive(args.as_of)
        elif args.mode=="produce":
            value=produce()
        else:
            value=readback()
    except (OSError,ValueError,KeyError,TypeError) as exc:
        print(json.dumps({"status":"REJECTED","reason":str(exc)},ensure_ascii=False))
        raise SystemExit(2) from exc
    print(json.dumps(value,indent=2,ensure_ascii=False))


if __name__=="__main__":
    main()
