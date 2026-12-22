"""Bounded cross-case PIT, frozen score and original 02 intake audit."""
from contextlib import closing
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from zipfile import ZipFile


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
RESEARCH = HERE.parent
MAP = HERE.parents[2]
SELECTION = RESEARCH.parent/"selection"
PORTAL = PROJECT/"05_数据与运行支撑/Investment_OS_2.0"
BASE = MAP/"V1.2_P2固定样例联验/one_command_run_001"
TARGET_CLI = PROJECT/"02_因子研究与量化选股/V1.2选股制作/build_p1_target.py"
DB = "feedback_receipts.sqlite3"
RECEIPT_STATE = RESEARCH/"wave17/moderator_canonical/state"
POLICY_STATE = RESEARCH/"wave22/moderator_canonical/state"
LICENSE = PROJECT/"因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2/修正与框架交接.md"
SEC = PROJECT/"因子研究与量化选股/研究数据/云端归档_2026-11-30/staging_raw/submissions.zip"


def dump(path, item):
    path.write_text(json.dumps(item,ensure_ascii=False,indent=2)+"\n")


def digest(obj):
    return sha256(json.dumps(obj,sort_keys=True,separators=(",",":")).encode()).hexdigest()


def z(value):
    return value.isoformat().replace("+00:00","Z")


def time(value):
    return datetime.fromisoformat(value)


def previous(value):
    return z(time(value)-timedelta(microseconds=1))


class Audit:
    def __init__(self, run):
        self.run = run
        self.inputs = {}
        self.commands = []

    def raw(self, path):
        body = path.read_bytes()
        self.inputs[str(path.relative_to(PROJECT))] = sha256(body).hexdigest()
        return body

    def read(self, path):
        return json.loads(self.raw(path))

    def evidence(self, rel):
        path = (RESEARCH/rel).resolve()
        return self.read(path), str(path.relative_to(PROJECT))

    def check(self, ok, label):
        if not ok:
            raise ValueError(label)
        self.checks.append(label)

    def command(self, label, path, *args, cwd=PROJECT):
        cmd = [sys.executable,"-B",str(path),*map(str,args)]
        run = subprocess.run(cmd,cwd=cwd,text=True,capture_output=True,timeout=30)
        response = json.loads(run.stdout) if run.stdout else None
        record = {"label":label,"cwd":str(cwd.relative_to(PROJECT)),"command":cmd,
                  "exit_code":run.returncode,"stdout":response,"stderr":run.stderr}
        self.commands.append(record)
        return record

    def native(self, label, *args):
        return self.command(label,"-m","domains.historical_performance.feedback","--state-dir",self.run/"state",
                            *args,cwd=PORTAL)

    def target_catalog(self):
        path = SELECTION/"candidates"
        receipts = {r["batch_id"]:r for r in self.read(path/"receipts.json")}
        targets = []
        for file in sorted(path.glob("*-20*.json")):
            data = self.read(file)
            target = data["target"]
            r = receipts[target["batch_id"]]
            self.check(data["target_id"] == digest(target) and target["bindings"] == r["bindings"]
                       and time(target["decision_at"]) == time(r["decision_at"])
                       and time(target["earliest_execution_at"]) == time(r["earliest_execution_at"])
                       and target["scope"] == "historical_research_only",
                       "frozen 02 envelope and score receipt match "+file.name)
            targets.append((file,data))
        self.check(len(targets) == len(receipts) == 6, "six explicit 2021 frozen targets and score receipts")
        return targets, receipts

    def target_match(self, case, targets, receipts):
        hits = []
        for path,envelope in targets:
            t = envelope["target"]
            if time(t["decision_at"]) != time(case["decision_at"]):
                continue
            for row in t["positions"]:
                if row["security_id"] == case["original_score_security_id"]:
                    receipt = receipts[t["batch_id"]]
                    hits.append({"target_id":envelope["target_id"],"batch_id":t["batch_id"],
                                 "target_file":str(path.relative_to(PROJECT)),
                                 "target_file_sha256":self.inputs[str(path.relative_to(PROJECT))],
                                 "decision_at":z(time(t["decision_at"])),
                                 "earliest_execution_at":z(time(t["earliest_execution_at"])),
                                 "position":row,"matching_score_batch_verified_against_frozen_inputs":
                                     receipt["canonical_score_comparisons"] == receipt["valid_score_count"]})
        return hits

    def expanded_score_scan(self, cases, original_targets):
        archive=RESEARCH.parent/"execution/wave5/target_scan"
        source=archive/"targets.json"
        expanded=self.read(source)
        receipt=self.read(archive/"scan_receipt.json")
        self.check(receipt["status"]=="PASS" and len(expanded)==receipt["batches"]==96
                   and receipt["months"]==48 and self.inputs[str(source.relative_to(PROJECT))]==receipt["targets_sha256"],
                   "frozen 2018–2021 48-month, 96-target archive matches its source receipt")
        original={e["target"]["batch_id"]:e for _,e in original_targets}
        decisions=set()
        hits=[]
        for item in expanded:
            env,checked=item["envelope"],item["receipt"]
            target=env["target"]
            decision=time(target["decision_at"])
            decisions.add(decision)
            self.check(env["target_id"]==digest(target) and checked["batch_id"]==target["batch_id"]
                       and checked["bindings"]==target["bindings"] and time(checked["decision_at"])==decision
                       and checked["canonical_score_comparisons"]==checked["valid_score_count"],
                       "expanded verified scoring and envelope "+target["batch_id"])
            if target["batch_id"] in original:
                base=original[target["batch_id"]]["target"]
                self.check(all(target[k]==base[k] for k in ("decision_at","positions","earliest_execution_at")),
                           "expanded policy preserves the six original score positions "+target["batch_id"])
            for case in cases:
                if decision==time(case["decision_at"]):
                    for pos in target["positions"]:
                        if pos["security_id"]==case["original_score_security_id"]:
                            hits.append({"symbol":case["symbol"],"decision_at":z(decision),"rank":pos["rank"],
                                         "batch_id":target["batch_id"],"expanded_research_target_id":env["target_id"]})
        self.check(len(decisions)==48 and sorted(hit["symbol"] for hit in hits)==["AMTX","BRPA","MARA"],
                   "expanded 48-decision cross-check finds the same three exact joins")
        return {"envelopes":96,"decisions":48,"first_decision_at":z(min(decisions)),"last_decision_at":z(max(decisions)),
                "source_path":str(source.relative_to(PROJECT)),"hits":hits,
                "expanded_policy_ids_do_not_replace_original_native_02_target_ids":True}

    def case_catalog(self):
        def row(case_id, symbol, card, source, public, archived, market, session, score_id=None):
            return {"case_id":case_id,"symbol":symbol,"security_id":card["instrument_id"],"card_id":card["card_id"],
                    "decision_at":card["decision_at"],"original_score_security_id":score_id,
                    "public_evidence":public,"known_source_archive_at":archived,
                    "market_observation":market,"observation_session_open":session,
                    "local_research_source":source,"research_reference_cap_usd":card.get("case_buy_price_cap")}

        cases = []
        for rel,key,market,session in (
            ("wave14/mara_case.json","mara-mom12m-202105","split_adjusted_daily_open_reference_only","2021-06-01T13:30:00Z"),
            ("wave17/amtx_managed_case.json","amtx-russell-reconstitution-short-term-202106","split_adjusted_daily_open_reference_only","2021-07-01T13:30:00Z"),
        ):
            bundle,source = self.evidence(rel)
            card = bundle["card"]
            items=[]
            for record in bundle["archival_evidence"]:
                e = record["data"]
                items.append({"id":record["id"],"public_or_model_available_at":e["available_at"],
                              "published_at":e["published_at"],"url":e.get("url"),
                              "included_at_decision":record["id"] in card["evidence_ids"]})
            self.check(all(time(x["public_or_model_available_at"]) <= time(card["decision_at"]) for x in items
                           if x["included_at_decision"]), card["symbol"]+" has visible source before frozen 02 decision")
            cases.append(row(key,card["symbol"],card,source,items,bundle["research_material_archived_at"],
                             {"scope":market},session,card["licensed_score_security_id"]))

        macys,source=self.evidence("wave21/moderator_refusal/decision_evidence.json")
        wave6,_=self.evidence("wave6/replay.json")
        value,value_source=self.evidence("moderator_verify_001/01_value_initial.json")
        old_packet,_=self.evidence("moderator_verify_001/input.json")
        value_end,_=self.evidence("moderator_verify_001/01_value_withdraw.json")
        final=wave6["result"]["final"]
        cases.append(row("macys-short-term-2024q3","M",macys["native_decision"],source,
                         [{"id":final["release_id"],"public_or_model_available_at":final["issuer_research_available_at_utc"],
                           "sec_accepted_after_decision":macys["issuer_item_8_01_record"]["accepted_at_utc"],
                           "url":final["issuer_source"]["primary_url"]}],
                         macys["capture_at"],{"scope":"backfilled_daily_bar_only","open_reference_usd":"14.90"},
                         final["prices"]["daily_bar_label_utc"]))
        cases.append(row("macys-value-202411","M",value["card"],value_source,
                         [{"id":"original_10k_and_research_close","superseded_at":value_end["change"]["effective_at"],
                           "prior_annual_filing_source":next(v["data"]["source"]["url"] for v in old_packet["versions"]
                                                              if v["id"]=="M-FY2023-REV1")}],
                         old_packet["captured_at"],
                         {"scope":"historical_reference_cap_then_candidate_withdrawn_before_next_open"},
                         value["card"]["case_next_session_open"]))

        citi,source=self.evidence("wave10/replay.json")
        c=citi["cards"]["initial"]
        e=citi["snapshots"]["initial"]["evidence"]["CITI_EARNINGS"]["data"]
        cases.append(row("citi-value-2024q3","C",c,source,[{"id":"c_q3","public_or_model_available_at":e["available_at"],
                         "url":e["payload"]["issuer_pdf"]}],citi["local_source_capture_at"],
                         {"scope":"retrospective_bar_above_unapproved_case_cap","open_reference_usd":citi["valuation"]["next_session_open_reference_usd"]},
                         c["planned_first_followup_open"]))

        zoom,source=self.evidence("wave13/verification.json")
        print_only,_=self.evidence("wave12/funds_gate.json")
        zoom_release,_=self.evidence("wave12/research_evidence.json")
        pre,_=self.evidence("wave13/preopen.json")
        tick=print_only["native_event"]
        removal=pre["research_sell_updates_before_loo"][0]
        self.check(removal["vendor_receive_at"] < zoom["feed_order_cutoffs"]["LOO"] < tick["vendor_receive_utc"]
                   and removal["removed_shares"]==965, "Zoom tracked sell was removed before cutoff and native print arrived afterwards")
        cases.append(row("zoom-20230822-pre-open","ZM",zoom["research_card"],source,
                         [{"id":"earnings","public_or_model_available_at":zoom_release["release"]["first_historical_read_at"],
                           "url":zoom_release["release"]["source"]}],zoom["research_card"]["source_archived_at"],
                         {"scope":"date_matched_native_auction_and_partial_book_research_only","opening_cross_usd":tick["price_usd"],
                          "native_match_number":tick["match_number"],"matched_shares":tick["matched_shares"],
                          "vendor_receive_at":tick["vendor_receive_utc"],"loo_cutoff":zoom["feed_order_cutoffs"]["LOO"],
                          "tracked_sell_removed_at":removal["vendor_receive_at"],"tracked_sell_removed_shares":965},
                         "2023-08-22T13:30:00Z"))

        nvda,source=self.evidence("wave8/temporary_intake.json")
        n=nvda["card"]
        e=next(item["data"] for item in nvda["snapshot"]["versions"] if item["id"]=="NVDA-ISSUER_RELEASE")
        cases.append(row("nvda-2026q3","NVDA",n,source,
                         [{"id":"issuer_release","public_or_model_available_at":e["available_at"],"url":e["payload"]["issuer_source"],"sec_accepted_at":e["payload"]["sec_accepted_at_utc"]}],
                         n["local_intake_at"],{"scope":"third_party_index_and_vendor_bar_only",
                           "third_party_cross_usd":nvda["price_review"]["reported_cross"]["reported_opening_price_usd"],
                           "open_reference_usd":nvda["price_review"]["yahoo_daily_open_usd"]},
                         n["planned_review_session_open"]))
        cases.append(self.brpa(row))
        return cases

    def brpa(self, row):
        official=self.read(HERE/"public_review.json")
        scenario,path=self.evidence("../selection/wave2/moderator_recheck/label_overlay.json")
        terms,_=self.evidence("../selection/wave2/public_terms.json")
        with ZipFile(SEC) as archive:
            raw = archive.read("CIK0001719406.json")
        issuer=json.loads(raw)
        sec=issuer["filings"]["recent"]
        accepted=[]
        for code in (official["accession"],*official["later_filing_accessions"]):
            i=sec["accessionNumber"].index(code)
            accepted.append({"accession":code,"form":sec["form"][i],"accepted_at":z(time(sec["acceptanceDateTime"][i])),
                             "path":sec["primaryDocument"][i]})
        cutoff=z(time(scenario["signal_available_at"]))
        quote=scenario["endpoints"][0]
        self.check(int(issuer["cik"]) == 1719406 and official["security_id"]==scenario["security_id"]
                   and official["old_cusip"]==quote["exact_effective_cusip"]==terms["ordinary_share"]["before_cusip"]
                   and official["symbol"]==quote["exact_effective_ticker"]
                   and accepted[0]["accepted_at"]==official["accepted_at_utc"] < official["historical_public_bound_utc"] < cutoff
                   and all(time(f["accepted_at"])>time(scenario["entry_at"]) for f in accepted[1:])
                   and scenario["policy"]["opens_are_not_fills"] is True, "BRPA original common, prior SEC vote, later filings and 02 clock align")
        card={"publisher":"01","purpose":"bounded_public_historical_research","path":"short_term",
              "decision":"research_observation_only","symbol":"BRPA","instrument_id":official["permanent_security_id"],
              "decision_at":cutoff,"source_accession":official["accession"],"evidence_ids":[official["document_id"]],
              "buy_price_cap":None,"valid_until":None,"executable_quote_usd":None,"execution_eligible":False,"order_target":None}
        card["card_id"]=digest(card)
        dump(self.run/"brpa_candidate.json",card)
        case=row("brpa-charter-extension-202104","BRPA",card,path,
                 [{**official,"local_sec_submission_member_sha256":sha256(raw).hexdigest(),"replayed_acceptances":accepted}],
                 official["reviewed_at"],{"scope":"afterwards_split_adjusted_daily_bar_unit_conversion",
                  "bar_open_reference_usd":quote["inferred_2021_nominal_open"],"observed_vendor_update_date":quote["supplier_last_updated"]},
                 z(time(scenario["entry_at"])),official["security_id"])
        return case

    def portal_controls(self, cases):
        state=self.run/"state"
        state.mkdir()
        db=RECEIPT_STATE/DB
        policy=POLICY_STATE/"policies.sqlite3"
        for path in (db,policy):
            self.raw(path)
            shutil.copyfile(path,state/path.name)
        with closing(sqlite3.connect(db.as_uri()+"?mode=ro&immutable=1",uri=True)) as conn:
            existing={r["case_id"]:r for (body,) in conn.execute(
                "select body from portal_records where kind=?",("01_research_annotation",)) if (r:=json.loads(body))}
        self.check(set(existing)=={"mara-mom12m-202105","amtx-russell-reconstitution-short-term-202106"},
                   "verified managed source contains the two real 02 research receipts")
        sys.path.insert(0,str(PORTAL))
        from domains.user_config.store import ACCOUNT, SimulationPolicies
        with closing(sqlite3.connect((state/policy.name).as_uri()+"?mode=ro&immutable=1",uri=True)) as conn:
            versions=SimulationPolicies.read_owner(conn,"config",ACCOUNT)
        for case in cases:
            key=case["case_id"]
            decision=case["decision_at"]
            cut=z(time(decision))
            policy_detail={strategy:SimulationPolicies.state_for(versions,strategy,cut)["effective_status"]
                           for strategy in ("short_term","value","combined")}
            self.check(set(policy_detail.values())=={"missing"},case["symbol"]+" no effective config at cutoff in bounded actual policy archive")
            case["historical_policy_readback"]=policy_detail
            if key not in existing:
                case["actual_02_receipt"]=None
                continue
            rec=existing[key]
            rid=rec["receipt_id"]
            earlier=self.native(key+"_historical","read-research","--receipt-id",rid,"--as-of",cut)
            one_us=self.native(key+"_immediate_before","read-research","--receipt-id",rid,"--as-of",previous(rec["received_at"]))
            exact=self.native(key+"_first","read-research","--receipt-id",rid,"--as-of",rec["received_at"])
            retry=self.native(key+"_repeat","receive-research","--case-id",key,"--card-id",rec["card_id"],
                              "--target-id",rec["original_02_target_id"])
            self.check(all(x["exit_code"]==2 and x["stdout"]["reason"]=="RESEARCH_RECEIPT_NOT_VISIBLE" for x in (earlier,one_us))
                       and exact["exit_code"]==retry["exit_code"]==0 and exact["stdout"]==retry["stdout"]==rec
                       and rec["status"]=="RESEARCH_EVIDENCE_ACCEPTED"
                       and rec["analysis_eligibility"]["status"]=="NO_ANALYSIS_TARGET"
                       and rec["historical_project_ingestion_at"] is rec["analysis_target"] is rec["order_target"] is None,
                       case["symbol"]+" established research-only acceptance and original temporal refusals")
            case["actual_02_receipt"]=rec

        brpa=cases[-1]
        original=brpa["frozen_02_matches"][0]
        args=("--card-id",brpa["card_id"],"--target-id",original["target_id"])
        for key,reason in ((brpa["case_id"],"RESEARCH_CASE_UNKNOWN"),
                           ("mara-mom12m-202105","RESEARCH_CARD_BINDING_MISMATCH"),
                           ("amtx-russell-reconstitution-short-term-202106","RESEARCH_CARD_BINDING_MISMATCH")):
            bad=self.native("BRPA_via_"+key,"receive-research","--case-id",key,*args)
            self.check(bad["exit_code"]==2 and bad["stdout"]["reason"]==reason,"BRPA original managed intake "+reason+" via "+key)
        self.check((state/DB).read_bytes()==db.read_bytes() and (state/policy.name).read_bytes()==policy.read_bytes(),
                   "all original receipts and policy rows byte-identical after native read/retry/refused registrations")

        control=self.read(BASE/"02_target.json")
        common=("--manifest-sha256",control["target"]["manifest_sha256"])
        ref=self.command("original_synthetic_02_control",TARGET_CLI,"--card",BASE/"01_value.json",*common)
        refusal=self.command("actual_BRPA_01_observation_into_original_P1_02",TARGET_CLI,"--card",self.run/"brpa_envelope.json",*common)
        self.check(ref["exit_code"]==0 and ref["stdout"]==control and refusal["exit_code"]==1
                   and refusal["stdout"] is None and "UNSUPPORTED_CARD_SCOPE" in refusal["stderr"],
                   "synthetic control succeeds and the unchanged sizing entry refuses the real observation")

    def verify(self):
        self.checks=[]
        self.raw(LICENSE)
        self.read(RESEARCH/"wave12/source_review.json")
        self.read(RESEARCH/"wave9/minimum_authorized_quote_file.json")
        older=self.read(MAP/"V1.2中控联调/2018_真实反向订单净额验收.json")
        self.check(older["check"]["status"]=="PASS" and older["equal_modeled_book"],
                   "older 2018 control is a different period and modeled research, with no pivot into these decisions")
        for source in (PORTAL/"domains/historical_performance/research_registration.py",
                       PORTAL/"domains/historical_performance/feedback.py",TARGET_CLI):
            self.raw(source)
        targets,receipts=self.target_catalog()
        cases=self.case_catalog()
        for case in cases:
            case["frozen_02_matches"]=self.target_match(case,targets,receipts)
            case["strict_inputs"]={key:None for key in ("historical_project_intake","approved_analysis_permission",
                "strict_historical_eligibility","eligible_firm_quote_with_project_receive",
                "contemporaneous_funds_positions","authoritative_contemporaneous_price_limit")}
            case["strict_gate"]="NO_ANALYSIS_TARGET"
        matched=[case["symbol"] for case in cases if case["frozen_02_matches"]]
        self.check(matched==["MARA","AMTX","BRPA"] and all(len(case["frozen_02_matches"])==1 for case in cases
                   if case["frozen_02_matches"]), "same security and exact decision join produces three matches in the 2021 frozen targets")
        coverage_path=MAP/"V1.2中控联调/historical_open_coverage.json"
        coverage=self.read(coverage_path)
        self.check(coverage["candidate_positions"]==60 and coverage["executable_targets"]==0,
                   "original approved-locally open audit reports 60 research marks and zero executable targets")
        for case,rank in ((cases[0],1),(cases[1],6),(cases[-1],8)):
            match=case["frozen_02_matches"][0]
            self.check(match["position"]["rank"]==rank,case["symbol"]+" original selected rank preserved")
            found=[item for item in coverage["observations"] if item["target_id"]==match["target_id"]
                   and item["security_id"]==case["original_score_security_id"]
                   and time(item["open_at_utc"])==time(match["earliest_execution_at"])]
            self.check(len(found)==1 and found[0]["source_target_sha256"]==match["target_file_sha256"]
                       and found[0]["unadjusted_execution_price"] is found[0]["intraday_available_size"] is None,
                       case["symbol"]+" original same-target daily print explicitly lacks unadjusted execution price and size")
            case["market_observation"]["verified_frozen_daily_mark"]=found[0]
            case["market_observation"]["frozen_daily_mark_file"]=str(coverage_path.relative_to(PROJECT))
        expanded=self.expanded_score_scan(cases,targets)
        dump(self.run/"brpa_envelope.json",{"card":json.loads((self.run/"brpa_candidate.json").read_bytes())})
        self.portal_controls(cases)
        for case in cases:
            rec=case["actual_02_receipt"]
            if rec:
                self.check(rec["original_02_target_id"]==case["frozen_02_matches"][0]["target_id"],
                           case["symbol"]+" joined score target independently agrees with stored native receipt")
        for path,sha in self.inputs.items():
            self.check(sha256((PROJECT/path).read_bytes()).hexdigest()==sha,"source preserved "+Path(path).name)
        return {"status":"NO_STRICTLY_ACTIONABLE_CANDIDATE_IN_REVIEWED_SCOPE","cases":cases,
                "frozen_2021_batches":6,"expanded_verified_2018_2021":expanded,"exact_target_bindings":matched,
                "actual_historical_project_intakes":0,
                "strict_candidates":0,"sizing_outputs":0,
                "scope":"Eight named cases joined to six original 2021 target envelopes and the 96 independently score-checked expanded 2018–2021 envelopes. No claim about unsearched full-period score archives or external sources.",
                "inputs":self.inputs,"original_cli_commands":self.commands,"checks":self.checks}


if __name__=="__main__":
    label,=sys.argv[1:]
    if label in ("",".","..") or Path(label).name!=label:
        raise SystemExit("Supply a fresh wave23 run name")
    output=HERE/label
    output.mkdir()
    audit=Audit(output)
    try:
        result=audit.verify()
    except Exception as error:
        dump(output/"failure.json",{"error":repr(error),"checks":audit.checks,"commands":audit.commands})
        raise
    dump(output/"matrix.json",result)
    print("PASS",len(result["cases"]),"cases,",len(result["checks"]),"checks,",len(audit.commands),"native commands")
