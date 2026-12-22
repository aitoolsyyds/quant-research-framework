"""Bounded corporate-action labels and unmodified 02→03 replay on new isolated state."""
from collections import defaultdict
from datetime import date, datetime, time, timezone, timedelta
from decimal import Decimal
from fractions import Fraction
from hashlib import file_digest, sha256
import json
from pathlib import Path
import sys
from zipfile import ZipFile
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parents[1]
W5 = LANES/"execution/wave5"
W20 = LANES/"selection/wave20"
SEC = PROJECT/"因子研究与量化选股/研究数据/云端归档_2026-11-30/staging_raw/submissions.zip"
SHARADAR = PROJECT/"因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01"
ENGINE = PROJECT/"03_风控与交易执行/V1.2自有模拟/historical_portfolio.py"
NY = ZoneInfo("America/New_York")
EQUITY_LABELS = {("123496","201908"),("123498","202010")}

sys.path.insert(0,str(W20))
import replay_windows as native
source = native.source


def canonical(value):
    return value.isoformat().replace("+00:00","Z")


def available_day(displayed_date):
    return canonical(datetime.combine(date.fromisoformat(displayed_date)+timedelta(days=1),time(),NY)
                     .astimezone(timezone.utc))


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_bytes())


def dump(path, value):
    path.write_text(json.dumps(value,ensure_ascii=False,allow_nan=False,indent=2)+"\n")


def decimal_text(value):
    return str(Decimal(value.numerator)/Decimal(value.denominator))


class Replay:
    def __init__(self, output):
        self.output = output
        self.hashes = {}

    def bind(self, path, expected=None):
        path=path.resolve()
        with path.open("rb") as stream:
            sha=file_digest(stream,"sha256").hexdigest()
        check(expected is None or expected==sha,"SOURCE_DRIFT "+str(path))
        ref={"path":str(path.relative_to(PROJECT)),"sha256":sha,"bytes":path.stat().st_size}
        self.hashes[ref["path"]]=ref
        return ref

    def load(self, path, expected=None):
        self.bind(path,expected)
        return read(path)

    def frozen_sources(self, ids):
        blocked = self.load(W20/"blocked_details.json")
        plan = self.load(W5/"coverage/coverage.json")
        self.bind(W5/"target_scan/scan_receipt.json")
        self.bind(W5/"target_scan/targets.json",plan["targets_sha256"])
        self.bind(ENGINE)
        self.bind(W20/"replay_windows.py")
        self.bind(Path(source.__file__))
        manifest=source.REPORT/"source_manifest.json"
        label_index={entry["path"]:entry for entry in self.load(manifest,plan["label_manifest_sha256"])["C_consumed_outputs"]}
        original_targets=source.files(W5/"target_scan")
        affected = [window for window in blocked["details"] if any(
            row["original_row"]["security_id"].split(":")[-1] in ids for row in window.get("labels",()))]
        keys=sorted({(w["factor"],month) for w in affected for month in w["score_months"]})
        targets={key:original_targets[key] for key in keys}
        months={month for _,month in targets}
        labels,refs,opens={},{},{}
        for month in sorted(months):
            envelopes=[t for (factor,period),t in targets.items() if period==month]
            roster=set.union(*(source.positions(e) for e in envelopes))
            labels[month],refs[month]=source.labels_for(month,label_index,roster)
            self.bind(Path(refs[month]["path"]),refs[month]["sha256"])
            boundaries={(source.utc(row["expected_entry_at"]).isoformat(),source.utc(row["expected_exit_at"]).isoformat())
                        for row in labels[month].values() if row["expected_entry_at"] and row["expected_exit_at"]}
            check(len(boundaries)==1,"FROZEN_AMBIGUOUS_WINDOW "+month)
            opens[month]=boundaries.pop()
            check(all(source.utc(t["target"]["earliest_execution_at"]).isoformat()==opens[month][0] for t in envelopes),
                  "FROZEN_TARGET_CLOCK_MISMATCH")
        quote_ref=plan["quote_ref"]
        self.bind(Path(quote_ref["path"]),quote_ref["sha256"])
        self.bind(SHARADAR/"DATA_HANDOFF.md")
        grid=source.quote_grid(targets,labels,quote_ref)
        return affected,plan,targets,labels,refs,opens,grid,quote_ref

    def official_sources(self, terms):
        primary=self.load(HERE/"public_capture.json")
        marks={"ecyt_nasdaq.html":("29269A102","December 24, 2018","$24.00"),
               "dmtk_nasdaq.html":("G2379F108","24984K105","1 for 2","August 30, 2019"),
               "kblm_nasdaq.html":("48242A104","68236V104","November 9, 2020")}
        for name,literals in marks.items():
            info=primary["sources"][name]
            path=HERE/"public"/name
            self.bind(path,info["sha256"])
            check(info["status"]==200 and all(word in path.read_text() for word in literals),"OFFICIAL_SOURCE_MISMATCH "+name)
        print_source={}
        with ZipFile(SEC) as archive:
            for sid,terms_row in terms.items():
                member=f"CIK{terms_row['cik']}.json"
                raw=archive.read(member)
                packet=json.loads(raw)
                check(int(packet["cik"])==int(terms_row["cik"]),"EDGAR_CIK_MISMATCH")
                index=packet["filings"]["recent"]
                picked=[]
                for code in terms_row["accessions"]:
                    j=index["accessionNumber"].index(code)
                    if code=="0001104659-18-062642":
                        check(index["form"][j]=="8-K","ECYT_ANNOUNCEMENT_FORM")
                    picked.append({"accession":code,"form":index["form"][j],"filed":index["filingDate"][j],
                                   "accepted_at":canonical(datetime.fromisoformat(index["acceptanceDateTime"][j])),
                                   "public_research_bound_utc":available_day(index["filingDate"][j]),
                                   "document":index["primaryDocument"][j]})
                print_source[sid]={"archive":str(SEC.relative_to(PROJECT)),"member":member,
                                   "member_sha256":sha256(raw).hexdigest(),"receipts":picked}
        return primary,print_source

    def observations(self, affected, terms, labels, quote_ref):
        tk=SHARADAR/"clean/tickers.parquet"
        actions=SHARADAR/"clean/actions.parquet"
        self.bind(tk)
        self.bind(actions)
        rows=pq.read_table(tk,filters=[("table","==","stocks"),("permaticker","in",list(terms))]).to_pylist()
        identity={r["permaticker"]:{k:r[k] for k in ("table","ticker","name","cusips","firstpricedate","lastpricedate","secfilings")}
                  for r in rows}
        check(set(identity)==set(terms) and len(rows)==len(terms),"PERMANENT_SHARE_CLASS_MISMATCH")
        for sid in terms:
            check(all(cusip in identity[sid]["cusips"].split() for cusip in terms[sid]["cusips"] if cusip)
                  and f"CIK={terms[sid]['cik']}" in identity[sid]["secfilings"],"CUSIP_OR_ISSUER_MISMATCH "+sid)
        selected=defaultdict(list)
        for window in affected:
            for row in window["labels"]:
                base=row["original_row"]
                sid=base["security_id"].split(":")[-1]
                if sid not in terms:
                    continue
                month=row["score_month"]
                check(base==labels[month][base["security_id"]] and base["label_status"]=="action_unresolved"
                      and not base["forward_return"],"ORIGINAL_LABEL_NOT_PRESERVED")
                selected[sid,month].append({"window_order":window["window_order"],
                                             "window_months":window["score_months"],"factor":window["factor"],
                                             "frozen_refusal_seen_in_window":window["inherited_reason"],
                                             "source":row["source"],"original_row":base})
        tickers={r["ticker"]:sid for sid,r in identity.items()}
        source_actions=pq.read_table(actions,filters=[("ticker","in",list(tickers)),("date",">=","2018-01-01"),
                                                     ("date","<=","2021-01-01")]).to_pylist()
        grouped=defaultdict(list)
        for r in source_actions:
            grouped[tickers[r["ticker"]]].append(r)
        start_ends={date.fromisoformat(row["original_row"][f"{side}_at"][:10])
                    for uses in selected.values() for row in uses for side in ("entry","exit")}
        original=pq.read_table(Path(quote_ref["path"]),filters=[("permaticker","in",[int(x) for x in terms]),
                                ("date","in",sorted(start_ends))]).to_pylist()
        quotes={}
        for row in original:
            row={**row,"date":row["date"].isoformat(),"lastupdated":row["lastupdated"].isoformat()}
            key=str(row["permaticker"]),row["date"]
            check(key not in quotes,"DUPLICATE_FROZEN_OPEN")
            quotes[key]=row
        return identity,grouped,quotes,selected

    def candidate(self, sid, month, uses, terms, quote_rows, actions):
        original=uses[0]["original_row"]
        start,end = original["entry_at"][:10],original["exit_at"][:10]
        entry,exit_open=quote_rows.get((sid,start)),quote_rows.get((sid,end))
        check(entry and entry["zero_volume"] is False and entry["field_issue_mask"]==0,"MISSING_OR_ZERO_ENTRY")
        valid_exit=exit_open is not None and exit_open["zero_volume"] is False and exit_open["field_issue_mask"]==0
        entry_price=Fraction(str(entry["open"]))
        case={"security_id":original["security_id"],"score_month":month,"strategy":uses[0]["factor"],
              "window_orders":[u["window_order"] for u in uses],"original_label":original,
              "cash_credited_to_account_at":terms["actual_cash_date"],"before_stock_open":entry,
              "after_stock_open":exit_open,"cash_claim_usd":terms.get("cash_claim_usd_per_original_share"),
              "counterexample":terms["counterexample"],
              "supplier_actions_near_boundaries":[a for a in actions if start<=a["date"]<=end],
              "frozen_modeled_exit_open_usd":None,"official_frozen_label_replace":False}
        if (sid,month) in EQUITY_LABELS or sid=="123496":
            check(valid_exit and exit_open["open"]>0,"UNSUPPORTED_EXIT_OPEN")
            ratio=Fraction(str(exit_open["open"]))/entry_price
            f1=Fraction(str(entry["closeunadj"]))/Fraction(str(entry["close"]))
            f2=Fraction(str(exit_open["closeunadj"]))/Fraction(str(exit_open["close"]))
            case["frozen_modeled_exit_open_usd"]=str(exit_open["open"])
            exact={"open_to_open_fraction":str(ratio-1),"open_to_open_return_decimal":decimal_text(ratio-1),
                   "entry_nominal_usd_derived":decimal_text(entry_price*f1),
                   "exit_nominal_usd_derived":decimal_text(Fraction(str(exit_open["open"]))*f2),
                   "entry_adjustment_nominal_over_normalized":str(f1),"exit_adjustment_nominal_over_normalized":str(f2),
                   "cash_credit_assumed_for_estimate":False}
            case["economics"]=exact
            if (sid,month)==("123496","201908"):
                check(start>=terms["effective_venue_date"] and f1==f2==1
                      and all(a["action"] in ("tickerchangefrom","tickerchangeto","namechangefrom","namechangeto",
                                             "sicchangefrom","sicchangeto","spacmerger") for a in case["supplier_actions_near_boundaries"]),
                      "POST_EFFECTIVE_DMTK_MISMATCH")
                case.update(status="EXACT_MODELED_OPEN_TO_OPEN_LABEL",policy_id="V1.2_DMTK_POST_SPLIT_COMMON_OPEN_TO_OPEN_V1",
                            policy="One post-split common share observed DMTK to DMTK. Zero corporate cash for this newly entered interval.")
            elif (sid,month)==("123496","201907"):
                check(f1==Fraction(1,2) and f2==1,"DMTK_SPLIT_UNITS_MISMATCH")
                odd_return=(Fraction(str(exit_open["open"]))/(entry_price*f1))-1
                case.update(status="CONDITIONAL_EVEN_LOT_ONLY",policy_id="V1.2_CNAC_TWO_OLD_TO_ONE_DMTK_EVEN_LOT_RESEARCH_V1",
                            illustrative_single_odd_old_share_return_fraction=str(odd_return),
                            policy="Two legacy ordinary shares continue as one DMTK share if not redeemed. A 1-share lot receives one rounded-up share. No cash in lieu. No permission to generalize to fractional modeled holdings or assume a holder election.")
            else:
                check(f1==f2==Fraction(1,3800),"KBLM_COMMON_PRICE_UNIT_MISMATCH")
                case.update(status="CONDITIONAL_NO_REDEMPTION_RESEARCH_LABEL",
                            policy_id="V1.2_KBLM_ATNF_COMMON_CONTINUITY_NO_REDEMPTION_RESEARCH_V1",
                            policy="One KBLM common remains one ATNF common only if there is no redemption election. Split-normalized endpoint unit is identical. No cash distribution attributed to this branch.",
                            original_eligible_redemption_election=None)
            case["adjusted_same_unit_multiplier"]="1"
        elif sid in ("195395","191767","194343"):
            check(not valid_exit and Fraction(str(entry["closeunadj"]))==Fraction(str(entry["close"])),
                  "CASH_LEG_OR_EXIT_SOURCE_MISMATCH")
            claim=Fraction(terms["cash_claim_usd_per_original_share"])
            case["economics"]={"claim_only_return_fraction":str(claim/entry_price-1),
                               "claim_only_return_decimal":decimal_text(claim/entry_price-1),
                               "cash_available_for_reuse":None,"tradable_exit_price":None}
            case.update(status="KNOWN_FIXED_CASH_LEG_UNKNOWN_CVR_AND_SETTLEMENT" if sid=="194343"
                        else "KNOWN_CASH_CLAIM_NO_ELIGIBLE_EXIT_OR_CASH_CREDIT",
                        policy="Face value of the fixed contractual claim for an ordinary non-appraisal holder. No executable exit or cash posting. For TTPH this is only the fixed leg.")
        else:
            check(not valid_exit,"ANTH_EXPECTED_NO_NASDAQ_EXIT")
            case.update(status="BLOCKED_REQUIRED_OTC_OPEN_AND_APPROVAL",economics=None,
                        policy="The common stock continued over-the-counter. An issuer or OTC archive with eligible July 2 execution evidence and a governing cross-venue policy is required.")
        return case

    def run(self):
        terms=self.load(HERE/"public_terms.json")
        official,edgar=self.official_sources(terms)
        affected,coverage,targets,labels,refs,opens,grid,qref=self.frozen_sources(terms)
        identity,actions,quotes,selected=self.observations(affected,terms,labels,qref)
        candidates={}
        for (sid,month),uses in sorted(selected.items()):
            case=self.candidate(sid,month,uses,terms[sid],quotes,actions[sid])
            case.update(terms=terms[sid],identity=identity[sid],edgar=edgar[sid],archives=official["archived_at"])
            check(len({u["factor"] for u in uses})==1,"UNEXPECTED_MULTIPLE_STRATEGIES")
            try:
                checked_exit = source.checked_price(grid,case["security_id"],case["original_label"]["exit_at"])
            except ValueError as error:
                check(case["frozen_modeled_exit_open_usd"] is None,"NATIVE_EXIT_DISAGREES_WITH_SOURCE")
                case["native_exit_gate"]={"status":"REFUSED","reason":str(error)}
            else:
                check(checked_exit == Decimal(case["frozen_modeled_exit_open_usd"]),"NATIVE_EXIT_DISAGREES_WITH_SOURCE")
                case["native_exit_gate"]={"status":"PASS_MODELED_OPEN","open_usd":str(checked_exit)}
            case["historical_first_intake_at"]=None
            case["exact_label_earliest_possible_at"]=case["original_label"]["exit_at"] if (sid,month) in EQUITY_LABELS else None
            case["actual_cash_date_unknown_or_inapplicable"]=case["cash_credited_to_account_at"] is None
            candidates[sid,month]=case
            dump(self.output/f"{sid}_{month}.json",case)
        check(len(candidates)==7 and len(affected)==14,"FROZEN_REJECTION_COVERAGE_CHANGED")

        native_results=[]
        dmtk=next(row for row in affected if row["window_order"]==20)
        single_month={**dmtk,"window_order":None,"score_months":["201908"]}
        for window in [*affected,single_month]:
            factor=window["factor"]
            months=window["score_months"]
            order=window["window_order"]
            options={"quote_ref":qref,"grid":grid,"plan":coverage["scan_scope"],"opens_by_period":opens}
            def attempt(label_rows):
                return source.make_packet(factor,months,targets,label_rows,refs,**options)
            try:
                attempt(labels)
            except ValueError as e:
                old=str(e)
            else:
                raise ValueError("ORIGINAL_REJECTION_NO_LONGER_REPLAYED")
            check(old==window["inherited_reason"],"ORIGINAL_REFUSAL_CHANGED "+str(order))

            defs={key:c for key,c in candidates.items() if (20 if order is None else order) in c["window_orders"]
                  and key[1] in months and key in EQUITY_LABELS}
            row={"window_order":order,"factor":factor,"months":months,
                 "original_rejection":old,"native_receipt":None,"no_frozen_write":True}
            if defs:
                overlay={month:group.copy() for month,group in labels.items()}
                for (sid,month),c in defs.items():
                    r=overlay[month][c["security_id"]]
                    overlay[month][c["security_id"]]={**r,"label_status":"valid",
                                                    "forward_return":c["economics"]["open_to_open_return_decimal"]}
                try:
                    packet=attempt(overlay)
                    packet["label_bindings"]["supplement"]={
                        "scope":"LOCAL_RESEARCH_ONLY",
                        "exact_policy":{f"{sid}/{month}":c["policy_id"] for (sid,month),c in defs.items()},
                        "sealed_labels":[self.bind(self.output/f"{sid}_{month}.json") for sid,month in defs],
                        "official_frozen_label_admitted":False,
                    }
                    packet["research_report_sha256"]=native.hash_body(packet["label_bindings"])
                    for period in packet["periods"]:
                        period["close_ref"]=native.hash_body([qref["sha256"],period["close_at"],period["close_prices"],
                                                              packet["research_report_sha256"]])
                    expected=native.events_for(packet)
                except (ValueError,KeyError,ArithmeticError) as error:
                    row["candidate_native_result"]="REFUSED "+str(error)
                else:
                    folder=self.output/("dmtk_single_month_control" if order is None else f"window_{order:02d}")
                    folder.mkdir()
                    db=folder/"ledger.sqlite3"
                    first=native.persist(db,packet)
                    old_sha=self.bind(db)["sha256"]
                    check(first["events"]==expected and native.load_book(db,first["run_id"])==first
                          and native.persist(db,packet)==first and self.bind(db)["sha256"]==old_sha,
                          "NATIVE_ISOLATED_REPEAT_OR_REOPEN_CHANGED")
                    ids={c["security_id"] for c in defs.values()}
                    facts=[{**f,"at":event["as_of"],"modeled_open_usd":event["price_grid"][f["security_id"]]}
                           for event in first["events"] for f in event.get("fills",[]) if f["security_id"] in ids]
                    check(facts and all(Decimal(f["modeled_open_usd"])>0 and Decimal(f["notional"])>0 for f in facts),
                          "NATIVE_ADOPTED_SEAT_HAS_NO_VALID_FILLS")
                    for (_,month),case in defs.items():
                        seat=case["security_id"]
                        end=case["original_label"]["exit_at"]
                        check(any(event["kind"]=="settle" and source.utc(event["as_of"])==source.utc(end)
                                  and Decimal(event["cash_distributions"][seat])==0
                                  and Decimal(event["marks"][seat])==Decimal(case["frozen_modeled_exit_open_usd"])
                                  for event in first["events"]),"CANDIDATE_ZERO_CASH_OR_EXIT_MARK_CHANGED")
                    dump(folder/"03_packet.json",packet)
                    dump(folder/"03_book.json",first)
                    row.update(candidate_native_result="PASS_ISOLATED_RESEARCH",native_receipt={
                        "run_id":first["run_id"],"ledger_sha256":old_sha,"events":len(expected),
                        "affected_security_fills":facts,"reopened_and_duplicate_bytes_equal":True,
                        "end_cash_usd":first["events"][-1]["cash"],"cash_scope":"modeled simulation only"})
            if order is None:
                control = {**row,"same_original_10_security_target":True,"fixed_window_not_replaced":20}
            else:
                native_results.append(row)
        stable_phases={path:ref for path,ref in self.hashes.items() if not (PROJECT/path).is_relative_to(self.output)}
        for path,ref in stable_phases.items():
            self.bind(PROJECT/path,ref["sha256"])
        return {"status":"SCOPED_RESEARCH_AND_NATIVE_REPLAY","affected_windows":native_results,
                "dmtk_single_month_control":control,
                "cases":list(candidates.values()),"protected_input_sha256":stable_phases,
                "wave24_local_observed_at":canonical(datetime.now(timezone.utc)),
                "open_price_source":qref,"C00_full_factor_recomputes":0,"actual_broker_events":0,
                "frozen_labels_changed":0,"native_03_source":str(Path(native.events_for.__code__.co_filename).relative_to(PROJECT))}


if __name__=="__main__":
    label,=sys.argv[1:]
    if label in ("",".","..") or Path(label).name!=label:
        raise SystemExit("Provide a fresh Wave 24 leaf output directory")
    base=HERE/label
    base.mkdir()
    outcome=Replay(base).run()
    dump(base/"audit.json",outcome)
    print(len(outcome["cases"]),"label keys,",len(outcome["affected_windows"]),"original refusals;",
          [r["window_order"] for r in outcome["affected_windows"] if r.get("candidate_native_result")=="PASS_ISOLATED_RESEARCH"])
